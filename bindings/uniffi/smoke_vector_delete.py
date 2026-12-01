"""Tenant-vector deletion contracts against installed Python/native wheels."""

from __future__ import annotations

import asyncio
import tempfile
import time
import unittest

from helixdb import (
    AsyncClient,
    Client,
    Disk,
    IndexSpec,
    InMemory,
    PropertyValue,
    VectorDistanceMetric,
    g,
    read_batch,
    write_batch,
)


class VectorDeleteTests(unittest.IsolatedAsyncioTestCase):
    async def test_sync_memory(self):
        await self.exercise(synchronous=True, disk=False)

    async def test_sync_disk_reopen(self):
        await self.exercise(synchronous=True, disk=True)

    async def test_async_memory(self):
        await self.exercise(synchronous=False, disk=False)

    async def test_async_disk_reopen(self):
        await self.exercise(synchronous=False, disk=True)

    async def invoke(self, method, *args):
        if self.synchronous:
            return await asyncio.to_thread(method, *args)
        return await method(*args)

    async def query(self, client, traversal, *, write=False):
        batch = write_batch() if write else read_batch()
        request = batch.var_as("r", traversal).returning(["r"]).to_query_request()
        return (await self.invoke(client.query, request))["r"]

    async def exercise(self, *, synchronous, disk):
        self.synchronous = synchronous
        self.client_type = Client if synchronous else AsyncClient
        for flow in ("node", "edge", "cascade"):
            for state in (
                "absent",
                "indexed",
                "removed",
                "remove_in_batch",
                "no_tenant",
            ):
                with (
                    self.subTest(flow=flow, state=state),
                    tempfile.TemporaryDirectory() as root,
                ):
                    source = Disk(root, "vector-delete") if disk else InMemory("vector-delete")
                    await self.check_case(source, flow, state)

    async def check_case(self, source, flow, state):
        client = await self.invoke(self.client_type.embedded, source)
        node = flow == "node"
        label = "Document" if node else "LINK"
        index = IndexSpec.node_vector if node else IndexSpec.edge_vector
        select = g().n if node else g().e
        search = g().vector_search_nodes if node else g().vector_search_edges
        try:
            receipt = await self.query(
                client,
                g().create_index_if_not_exists(
                    index(label, "v", 2, VectorDistanceMetric.COSINE, "tenant")
                ),
                write=True,
            )
            deadline = time.monotonic() + 30
            while receipt.get("operation_id"):
                status = await self.query(client, g().get_index_operation(receipt["operation_id"]))
                if status["status"] == "succeeded":
                    break
                self.assertIn(status["status"], ("queued", "running", "retry_wait"), status)
                self.assertLess(time.monotonic(), deadline, status)
                await asyncio.sleep(0.02)

            vector = PropertyValue.f32_array([1.0, 0.0])
            properties = {"uuid": "target"}
            if state != "no_tenant":
                properties["tenant"] = "target"
            if state != "absent":
                properties["v"] = vector
            control = {"uuid": "control", "tenant": "other", "v": vector}
            if node:
                target_id = (
                    await self.query(client, g().add_n(label, properties).id(), write=True)
                )[0]
                control_id = (await self.query(client, g().add_n(label, control).id(), write=True))[
                    0
                ]
            else:
                endpoints = []
                for _ in range(4):
                    endpoints.append(
                        (await self.query(client, g().add_n("Endpoint").id(), write=True))[0]
                    )
                target_id = (
                    await self.query(
                        client,
                        g().n(endpoints[0]).add_e(label, endpoints[1], properties).id(),
                        write=True,
                    )
                )[0]
                control_id = (
                    await self.query(
                        client,
                        g().n(endpoints[2]).add_e(label, endpoints[3], control).id(),
                        write=True,
                    )
                )[0]

            expected = [] if state in ("absent", "no_tenant") else [target_id]
            self.assertEqual(
                await self.query(client, search(label, "v", [1.0, 0.0], 10, "target").id()),
                expected,
            )
            self.assertEqual(
                await self.query(client, search(label, "v", [1.0, 0.0], 10, "other").id()),
                [control_id],
            )
            if state == "removed":
                await self.query(client, select(target_id).remove_property("v"), write=True)
                self.assertEqual(
                    await self.query(client, search(label, "v", [1.0, 0.0], 10, "target").id()),
                    [],
                )

            if isinstance(source, Disk):
                await self.invoke(client.close)
                client = await self.invoke(self.client_type.embedded, source)

            if flow == "cascade":
                delete = g().n(endpoints[0]).drop()
            elif node:
                delete = select(target_id).drop()
            else:
                delete = g().drop_edge_by_id(target_id)
            batch = write_batch()
            if state == "remove_in_batch":
                batch = batch.var_as("removed", select(target_id).remove_property("v"))
            await self.invoke(
                client.query,
                batch.var_as("deleted", delete).returning([]).to_query_request(),
            )
            self.assertEqual(await self.query(client, select(target_id).count()), 0)
            self.assertEqual(
                await self.query(client, search(label, "v", [1.0, 0.0], 10, "target").id()),
                [],
            )
            self.assertEqual(
                await self.query(client, search(label, "v", [1.0, 0.0], 10, "other").id()),
                [control_id],
            )
            self.assertEqual(await self.query(client, select(control_id).count()), 1)
            if flow == "cascade":
                self.assertEqual(await self.query(client, g().n(endpoints[0]).count()), 0)
                self.assertEqual(await self.query(client, g().n(endpoints[1]).count()), 1)

            if isinstance(source, Disk):
                await self.invoke(client.close)
                client = await self.invoke(self.client_type.embedded, source)
                self.assertEqual(await self.query(client, select(target_id).count()), 0)
                self.assertEqual(
                    await self.query(client, search(label, "v", [1.0, 0.0], 10, "target").id()),
                    [],
                )
                self.assertEqual(
                    await self.query(client, search(label, "v", [1.0, 0.0], 10, "other").id()),
                    [control_id],
                )
        finally:
            await self.invoke(client.close)


if __name__ == "__main__":
    unittest.main(verbosity=2)
