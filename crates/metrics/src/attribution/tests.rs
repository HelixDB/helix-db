use std::collections::HashMap;

use super::*;

fn detect(variables: &[(&str, &str)], working_directory: Option<&Path>) -> Attribution {
    let variables: HashMap<String, String> = variables
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    Attribution::from_sources(
        |name| variables.get(name).cloned(),
        working_directory,
        false,
        None,
    )
}

fn project(url: &str) -> Option<ProjectId> {
    ProjectId::from_repository_url(url)
}

#[test]
fn every_url_form_of_one_repository_has_one_project_id() {
    let expected = project("github.com:owner/repo").expect("scp-like without user");
    for url in [
        "https://github.com/owner/repo",
        "https://github.com/owner/repo.git",
        "https://github.com/owner/repo/",
        "https://x-access-token:secret@github.com/Owner/Repo.git",
        "http://github.com:443/owner/repo",
        "ssh://git@github.com:22/owner/repo.git",
        "git@github.com:owner/repo.git",
        "  git@GitHub.com:/owner/repo.git/  ",
    ] {
        assert_eq!(project(url).as_ref(), Some(&expected), "{url}");
    }
    assert_ne!(
        project("https://gitlab.com/owner/repo"),
        Some(expected.clone())
    );
    assert_ne!(project("https://github.com/owner/other"), Some(expected));
}

#[test]
fn local_and_malformed_repositories_have_no_project_id() {
    for url in [
        "",
        "repo",
        "/srv/git/repo.git",
        "file:///srv/git/repo.git",
        "https://github.com",
        "https://github.com/",
        "git@github.com:",
        "./relative/path:repo",
        "C:\\work\\repo",
        "C:/repos/project.git",
        "d:repos/project",
    ] {
        assert_eq!(project(url), None, "{url}");
    }
}

#[test]
fn detects_each_ci_provider_and_ignores_disabled_flags() {
    for provider in CiProvider::ALL {
        assert_eq!(
            detect(&[(provider.marker(), "true")], None).environment(),
            Environment::Ci {
                ci_provider: provider
            },
            "{provider:?}"
        );
    }
    for disabled in ["", " ", "false", "FALSE", "0"] {
        assert_eq!(
            detect(&[("CI", disabled)], None).environment(),
            Environment::Host
        );
    }
    assert_eq!(
        detect(&[("CI", "true"), ("GITLAB_CI", "true")], None).environment(),
        Environment::Ci {
            ci_provider: CiProvider::Gitlab
        }
    );
}

#[test]
fn detects_kubernetes_then_container_then_host() {
    let kubernetes = [("KUBERNETES_SERVICE_HOST", "10.0.0.1")];
    assert_eq!(
        detect(&kubernetes, None).environment(),
        Environment::Kubernetes
    );
    let container = Attribution::from_sources(|_| None, None, true, None);
    assert_eq!(container.environment(), Environment::Container);
    assert_eq!(detect(&[], None).environment(), Environment::Host);
    assert_eq!(
        detect(
            &[("CI", "1"), ("KUBERNETES_SERVICE_HOST", "10.0.0.1")],
            None
        )
        .environment(),
        Environment::Ci {
            ci_provider: CiProvider::Other
        }
    );
}

#[test]
fn ci_repository_variables_match_the_local_remote() {
    let expected = project("git@github.com:owner/repo.git");
    let cases: [&[(&str, &str)]; 9] = [
        &[
            ("GITHUB_ACTIONS", "true"),
            ("GITHUB_REPOSITORY", "owner/repo"),
        ],
        &[
            ("GITHUB_ACTIONS", "true"),
            ("GITHUB_SERVER_URL", "https://github.com/"),
            ("GITHUB_REPOSITORY", "Owner/Repo"),
        ],
        &[
            ("GITLAB_CI", "true"),
            ("CI_PROJECT_URL", "https://github.com/owner/repo"),
        ],
        &[
            ("CIRCLECI", "true"),
            ("CIRCLE_REPOSITORY_URL", "git@github.com:owner/repo.git"),
        ],
        &[
            ("BUILDKITE", "true"),
            ("BUILDKITE_REPO", "https://github.com/owner/repo.git"),
        ],
        &[
            ("JENKINS_URL", "https://ci"),
            ("GIT_URL", "https://github.com/owner/repo"),
        ],
        &[
            ("TF_BUILD", "True"),
            ("BUILD_REPOSITORY_URI", "https://github.com/owner/repo"),
        ],
        &[
            ("CODEBUILD_BUILD_ID", "b"),
            ("CODEBUILD_SOURCE_REPO_URL", "https://github.com/owner/repo"),
        ],
        &[
            ("DRONE", "true"),
            ("DRONE_GIT_HTTP_URL", "https://github.com/owner/repo.git"),
        ],
    ];
    for variables in cases {
        assert_eq!(
            detect(variables, None).project_id,
            expected,
            "{variables:?}"
        );
    }
    let bitbucket = [
        ("BITBUCKET_BUILD_NUMBER", "1"),
        (
            "BITBUCKET_GIT_HTTP_ORIGIN",
            "http://bitbucket.org/owner/repo",
        ),
    ];
    assert_eq!(
        detect(&bitbucket, None).project_id,
        project("git@bitbucket.org:owner/repo.git")
    );
    for provider in [CiProvider::Travis, CiProvider::Teamcity, CiProvider::Other] {
        assert_eq!(
            detect(&[(provider.marker(), "true")], None).project_id,
            None
        );
    }
}

#[test]
fn project_id_prefers_explicit_then_ci_then_git_remote() {
    let checkout = tempfile::tempdir().expect("checkout");
    std::fs::create_dir(checkout.path().join(".git")).expect("git dir");
    std::fs::write(
        checkout.path().join(".git/config"),
        "[remote \"origin\"]\n\turl = https://github.com/local/repo.git\n",
    )
    .expect("git config");
    let explicit = "0123456789abcdef0123456789abcdef";

    let attribution = detect(
        &[
            (PROJECT_ID_ENV, explicit),
            ("GITHUB_ACTIONS", "true"),
            ("GITHUB_REPOSITORY", "ci/repo"),
        ],
        Some(checkout.path()),
    );
    assert_eq!(
        attribution.project_id().map(ProjectId::as_str),
        Some(explicit)
    );
    assert_eq!(
        detect(
            &[("GITHUB_ACTIONS", "true"), ("GITHUB_REPOSITORY", "ci/repo")],
            Some(checkout.path())
        )
        .project_id,
        project("https://github.com/ci/repo")
    );
    assert_eq!(
        detect(&[], Some(checkout.path())).project_id,
        project("https://github.com/local/repo")
    );
    assert_eq!(
        detect(&[(PROJECT_ID_ENV, "bad\nvalue")], Some(checkout.path())).project_id,
        project("https://github.com/local/repo")
    );
    assert_eq!(detect(&[], None).project_id, None);
}

#[test]
fn deployment_id_prefers_explicit_over_storage() {
    let storage = DeploymentId::for_s3("bucket", "db/", None);
    let with = |variables: &[(&str, &str)]| {
        let variables: HashMap<&str, &str> = variables.iter().copied().collect();
        Attribution::from_sources(
            |name| variables.get(name).map(|value| (*value).to_owned()),
            None,
            false,
            storage.clone(),
        )
    };
    assert_eq!(
        with(&[(DEPLOYMENT_ID_ENV, "helix-internal-ci")])
            .deployment_id()
            .map(DeploymentId::as_str),
        Some("helix-internal-ci")
    );
    assert_eq!(with(&[]).deployment_id, storage);
    let oversized = "x".repeat(65);
    assert_eq!(
        with(&[(DEPLOYMENT_ID_ENV, oversized.as_str())]).deployment_id,
        storage
    );
    assert_ne!(
        DeploymentId::for_s3("bucket", "db/", None),
        DeploymentId::for_s3("bucket-db/", "", None),
        "parts are separated so concatenations cannot collide"
    );
}

#[test]
fn sessions_are_unique_per_runtime() {
    assert_ne!(
        detect(&[], None).session_id(),
        detect(&[], None).session_id()
    );
}

#[test]
fn reads_origin_through_worktree_and_submodule_git_files() {
    let root = tempfile::tempdir().expect("root");
    let common = root.path().join("main/.git");
    std::fs::create_dir_all(common.join("worktrees/feature")).expect("worktree dir");
    std::fs::write(
        common.join("config"),
        "[core]\n\turl = https://example.com/core\n[remote \"upstream\"]\n\turl = https://github.com/upstream/repo\n[remote  \"origin\"]\n\t# url = https://github.com/comment/repo\n\tURL = \"git@github.com:owner/repo.git\"\n",
    )
    .expect("config");
    std::fs::write(common.join("worktrees/feature/commondir"), "../..\n").expect("commondir");
    let worktree = root.path().join("feature");
    std::fs::create_dir_all(worktree.join("nested/dir")).expect("worktree");
    std::fs::write(
        worktree.join(".git"),
        format!("gitdir: {}\n", common.join("worktrees/feature").display()),
    )
    .expect("worktree pointer");
    assert_eq!(
        git_origin_url(&worktree.join("nested/dir")).as_deref(),
        Some("git@github.com:owner/repo.git")
    );

    let submodule = root.path().join("main/vendor/lib");
    std::fs::create_dir_all(common.join("modules/lib")).expect("module dir");
    std::fs::write(
        common.join("modules/lib/config"),
        "[remote \"origin\"]\n\turl = https://github.com/vendor/lib\n",
    )
    .expect("module config");
    std::fs::create_dir_all(&submodule).expect("submodule");
    std::fs::write(submodule.join(".git"), "gitdir: ../../.git/modules/lib\n")
        .expect("submodule pointer");
    assert_eq!(
        git_origin_url(&submodule).as_deref(),
        Some("https://github.com/vendor/lib")
    );
}

#[test]
fn repositories_without_origin_or_config_have_no_url() {
    let root = tempfile::tempdir().expect("root");
    assert_eq!(git_origin_url(root.path()), None);
    std::fs::create_dir(root.path().join(".git")).expect("git dir");
    assert_eq!(git_origin_url(root.path()), None);
    std::fs::write(
        root.path().join(".git/config"),
        "[remote \"upstream\"]\n\turl = https://github.com/upstream/repo\n",
    )
    .expect("config");
    assert_eq!(git_origin_url(root.path()), None);
    std::fs::remove_dir_all(root.path().join(".git")).expect("remove git dir");
    std::fs::write(root.path().join(".git"), "not a pointer").expect("bad pointer");
    assert_eq!(git_origin_url(root.path()), None);
}

#[test]
fn environment_serializes_flat() {
    #[derive(Serialize, Deserialize)]
    struct Client {
        #[serde(flatten)]
        environment: Option<Environment>,
    }
    let encoded = serde_json::to_string(&Client {
        environment: Some(Environment::Ci {
            ci_provider: CiProvider::GithubActions,
        }),
    })
    .expect("encode");
    assert_eq!(
        encoded,
        r#"{"environment":"ci","ci_provider":"github_actions"}"#
    );
    assert_eq!(
        serde_json::to_string(&Client {
            environment: Some(Environment::Container)
        })
        .expect("encode"),
        r#"{"environment":"container"}"#
    );
    assert_eq!(
        serde_json::to_string(&Client { environment: None }).expect("encode"),
        "{}"
    );
}

#[test]
fn forwards_every_marker_and_the_deployment_label() {
    let forwarded: Vec<_> = forwarded_env_vars().collect();
    assert!(CiProvider::ALL
        .iter()
        .all(|provider| forwarded.contains(&provider.marker())));
    assert!(forwarded.contains(&DEPLOYMENT_ID_ENV));
    assert!(!forwarded.contains(&PROJECT_ID_ENV));
}
