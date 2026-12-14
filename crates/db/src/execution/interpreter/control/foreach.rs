//! Executable `ForEach` batch interpretation.

use helix_ast::query::{self as ast_query, QueryValue};
use helix_ast::value::PropertyValue as AstPropertyValue;
use helix_planner::{context, exec, ir};

use super::super::{ExecutionContext, ExecutionValue};
use crate::error::{HelixDbError, Result};

#[derive(Debug, Clone, PartialEq)]
enum ForEachParamFrame {
    Ast(Vec<(ir::NonEmptyString, AstPropertyValue)>),
    Query(Vec<(ir::NonEmptyString, QueryValue)>),
}

#[derive(Debug)]
struct RestoredParamBinding {
    name: ir::NonEmptyString,
    ast: Option<AstPropertyValue>,
    query: Option<QueryValue>,
    ty: Option<ast_query::QueryParamType>,
}

#[derive(Debug)]
struct ForEachParamRestore(Vec<RestoredParamBinding>);

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) async fn execute_foreach(
        &mut self,
        param: &ir::NonEmptyString,
        body: &exec::ExecutableSubplan,
    ) -> Result<ExecutionValue> {
        let frames = self.foreach_param_frames(param)?;
        let param_restore = RestoredParamBinding::remove(&mut self.params, param.clone());
        // The fields each row declares, when the batch parameter is typed as
        // an array of objects with declared fields.
        let row_fields = param_restore.ty.as_ref().and_then(|ty| {
            let mut ty = ty;
            while let ast_query::QueryParamType::Nullable(inner) = ty {
                ty = inner;
            }
            let ast_query::QueryParamType::Array(row) = ty else {
                return None;
            };
            let mut row = row.as_ref();
            while let ast_query::QueryParamType::Nullable(inner) = row {
                row = inner;
            }
            let ast_query::QueryParamType::Record(fields) = row else {
                return None;
            };
            Some(fields)
        });
        // Membership sets are forgotten only when a binding they read
        // changes: the body runs with the batch parameter unbound.
        self.prepared_memberships
            .forget_params(|name| name == param);
        let result = async {
            let mut last = None;
            for frame in frames {
                self.check_execution_deadline()?;
                let restore = frame.apply_to(&mut self.params, row_fields);
                // Sets resolved from the bindings this frame replaces cannot
                // serve it,
                self.prepared_memberships
                    .forget_params(|name| restore.binds(name));
                let iteration = self.execute_subplan(body).await;
                // and sets resolved from its own bindings cannot outlive it.
                self.prepared_memberships
                    .forget_params(|name| restore.binds(name));
                restore.restore(&mut self.params);
                last = Some(iteration?);
            }
            Ok(last.unwrap_or_else(|| ExecutionValue::Stream(Vec::new())))
        }
        .await;
        param_restore.restore(&mut self.params);
        // Sets the body resolved while the batch parameter was unbound.
        self.prepared_memberships
            .forget_params(|name| name == param);
        result
    }

    fn foreach_param_frames(&self, param: &ir::NonEmptyString) -> Result<Vec<ForEachParamFrame>> {
        if let Some(value) = self.params.values.get(param) {
            return ast_foreach_frames(param, value);
        }

        if let Some(value) = self.params.query_values.get(param) {
            return query_parameter_frames(param, value);
        }

        Err(HelixDbError::UnboundParameter {
            used_as: crate::error::ParameterUse::ForEach,
            name: param.to_string(),
        })
    }
}

impl ForEachParamFrame {
    /// Bind this row's fields over the current bindings, returning what
    /// restores them.
    ///
    /// With `declared`, the row's declared fields, a query row also binds
    /// each field's declared type, so a nested `forEach` over a field knows
    /// its rows' fields. A declared field the row omits (only a nullable one
    /// may be) is unbound for the iteration: a binding of the same name from
    /// outside the loop, or from an enclosing row, never stands in for it.
    fn apply_to(
        self,
        params: &mut context::ParamBindings,
        declared: Option<&ast_query::ObjectFields>,
    ) -> ForEachParamRestore {
        match self {
            Self::Ast(fields) => {
                let mut restore = Vec::with_capacity(fields.len());
                for (name, value) in fields {
                    restore.push(RestoredParamBinding::remove(params, name.clone()));
                    params.values.insert(name, value);
                }
                ForEachParamRestore(restore)
            }
            Self::Query(fields) => {
                // Row fields come from an object's map, so they are in name
                // order and a binary search finds each declared one.
                let omitted = declared
                    .into_iter()
                    .flat_map(ast_query::ObjectFields::iter)
                    .filter(|(field, _)| {
                        fields
                            .binary_search_by(|(name, _)| (**name).cmp(*field))
                            .is_err()
                    })
                    .filter_map(|(field, _)| ir::NonEmptyString::new(field.to_owned()))
                    .collect::<Vec<_>>();
                let mut restore = Vec::with_capacity(fields.len() + omitted.len());
                for name in omitted {
                    restore.push(RestoredParamBinding::remove(params, name));
                }
                for (name, value) in fields {
                    restore.push(RestoredParamBinding::remove(params, name.clone()));
                    params.query_types.extend(
                        declared
                            .and_then(|declared| declared.get(&name))
                            .map(|ty| (name.clone(), ty.clone())),
                    );
                    params.query_values.insert(name, value);
                }
                ForEachParamRestore(restore)
            }
        }
    }
}

impl RestoredParamBinding {
    fn remove(params: &mut context::ParamBindings, name: ir::NonEmptyString) -> Self {
        Self {
            ast: params.values.remove(&name),
            query: params.query_values.remove(&name),
            ty: params.query_types.remove(&name),
            name,
        }
    }

    fn restore(self, params: &mut context::ParamBindings) {
        params.values.remove(&self.name);
        params.query_values.remove(&self.name);
        params.query_types.remove(&self.name);
        if let Some(value) = self.ast {
            params.values.insert(self.name.clone(), value);
        }
        if let Some(ty) = self.ty {
            params.query_types.insert(self.name.clone(), ty);
        }
        if let Some(value) = self.query {
            params.query_values.insert(self.name, value);
        }
    }
}

impl ForEachParamRestore {
    /// Whether this frame binds `name`.
    fn binds(&self, name: &ir::NonEmptyString) -> bool {
        self.0.iter().any(|binding| binding.name == *name)
    }

    fn restore(self, params: &mut context::ParamBindings) {
        for binding in self.0.into_iter().rev() {
            binding.restore(params);
        }
    }
}

fn ast_foreach_frames(
    param: &ir::NonEmptyString,
    value: &AstPropertyValue,
) -> Result<Vec<ForEachParamFrame>> {
    let AstPropertyValue::Array(rows) = value else {
        return Err(HelixDbError::Query(format!(
            "foreach batch entry expected `{param}` to be an array of objects"
        )));
    };
    rows.iter()
        .map(|row| match row {
            AstPropertyValue::Object(fields) => fields
                .iter()
                .map(|(name, value)| {
                    let Some(name) = ir::NonEmptyString::new(name.clone()) else {
                        return Err(HelixDbError::Query(
                            "foreach object field names must not be empty".to_string(),
                        ));
                    };
                    Ok((name, value.clone()))
                })
                .collect::<Result<Vec<_>>>()
                .map(ForEachParamFrame::Ast),
            AstPropertyValue::Null
            | AstPropertyValue::Bool(_)
            | AstPropertyValue::I64(_)
            | AstPropertyValue::DateTime(_)
            | AstPropertyValue::F64(_)
            | AstPropertyValue::F32(_)
            | AstPropertyValue::String(_)
            | AstPropertyValue::Bytes(_)
            | AstPropertyValue::I64Array(_)
            | AstPropertyValue::F64Array(_)
            | AstPropertyValue::F32Array(_)
            | AstPropertyValue::StringArray(_)
            | AstPropertyValue::Array(_) => Err(HelixDbError::Query(format!(
                "foreach batch entry expected `{param}` items to be objects"
            ))),
        })
        .collect()
}

fn query_parameter_frames(
    param: &ir::NonEmptyString,
    value: &QueryValue,
) -> Result<Vec<ForEachParamFrame>> {
    let QueryValue::Array(rows) = value else {
        return Err(HelixDbError::Query(format!(
            "foreach batch entry expected `{param}` to be an array of objects"
        )));
    };
    rows.iter()
        .map(|row| match row {
            QueryValue::Object(fields) => fields
                .iter()
                .map(|(name, value)| {
                    let Some(name) = ir::NonEmptyString::new(name.clone()) else {
                        return Err(HelixDbError::Query(
                            "foreach object field names must not be empty".to_string(),
                        ));
                    };
                    Ok((name, value.clone()))
                })
                .collect::<Result<Vec<_>>>()
                .map(ForEachParamFrame::Query),
            QueryValue::Null
            | QueryValue::Bool(_)
            | QueryValue::I64(_)
            | QueryValue::F64(_)
            | QueryValue::F32(_)
            | QueryValue::DateTime(_)
            | QueryValue::String(_)
            | QueryValue::Array(_) => Err(HelixDbError::Query(format!(
                "foreach batch entry expected `{param}` items to be objects"
            ))),
        })
        .collect()
}

#[cfg(test)]
mod tests;
