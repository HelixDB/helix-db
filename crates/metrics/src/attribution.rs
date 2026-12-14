//! Pseudonymous attribution sent with every telemetry envelope.
//!
//! An `installation_id` lives in the Helix home directory, so every fresh
//! container or CI run reports a new one. These values let analysis link those
//! installations back to one project or deployment without collecting IP
//! addresses, repository names or bucket names:
//!
//! - [`ProjectId`]: SHA-256 of the git repository (`host/owner/repo`), under a
//!   fixed domain prefix.
//!   The same repository gives the same ID on a laptop, in CI, and in
//!   containers started by `helix start`, which pass it in [`PROJECT_ID_ENV`].
//! - [`DeploymentId`]: [`DEPLOYMENT_ID_ENV`] as set, or a SHA-256 of an AWS S3
//!   bucket and database path, under another domain prefix.
//! - [`Environment`]: CI provider, Kubernetes, container or host.
//! - session ID: random per telemetry runtime. Query summaries are cumulative
//!   per session, so a session's last summary is its query count.

use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::query::ValidationError;

/// Explicit deployment label, for example `acme-prod`. It replaces any derived
/// deployment ID. Helix's own traffic uses `helix-internal-ci`,
/// `helix-internal-dev` and `helix-internal-cloud`.
pub const DEPLOYMENT_ID_ENV: &str = "HELIX_DEPLOYMENT_ID";
/// Project ID computed by the CLI and passed to containers it starts, which
/// have no git checkout to derive it from.
pub const PROJECT_ID_ENV: &str = "HELIX_TELEMETRY_PROJECT_ID";

const PROJECT_DOMAIN: &[u8] = b"helix-telemetry-project-v1";
const DEPLOYMENT_DOMAIN: &[u8] = b"helix-telemetry-deployment-v1";
const GCS_DEPLOYMENT_DOMAIN: &[u8] = b"helix-telemetry-deployment-gcs-v1";
const AZURE_DEPLOYMENT_DOMAIN: &[u8] = b"helix-telemetry-deployment-azure-v1";
const CONTAINER_MARKERS: [&str; 2] = ["/.dockerenv", "/run/.containerenv"];

/// CI service a process runs in, detected from the variable it always sets.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CiProvider {
    GithubActions,
    Gitlab,
    Circleci,
    Buildkite,
    Jenkins,
    AzurePipelines,
    Bitbucket,
    AwsCodebuild,
    Travis,
    Teamcity,
    Drone,
    /// Any other service that sets the conventional `CI` variable.
    Other,
}

impl CiProvider {
    /// Detection order: named providers first, the generic `CI` flag last.
    const ALL: [Self; 12] = [
        Self::GithubActions,
        Self::Gitlab,
        Self::Circleci,
        Self::Buildkite,
        Self::Jenkins,
        Self::AzurePipelines,
        Self::Bitbucket,
        Self::AwsCodebuild,
        Self::Travis,
        Self::Teamcity,
        Self::Drone,
        Self::Other,
    ];

    const fn marker(self) -> &'static str {
        match self {
            Self::GithubActions => "GITHUB_ACTIONS",
            Self::Gitlab => "GITLAB_CI",
            Self::Circleci => "CIRCLECI",
            Self::Buildkite => "BUILDKITE",
            Self::Jenkins => "JENKINS_URL",
            Self::AzurePipelines => "TF_BUILD",
            Self::Bitbucket => "BITBUCKET_BUILD_NUMBER",
            Self::AwsCodebuild => "CODEBUILD_BUILD_ID",
            Self::Travis => "TRAVIS",
            Self::Teamcity => "TEAMCITY_VERSION",
            Self::Drone => "DRONE",
            Self::Other => "CI",
        }
    }

    fn detect(lookup: &impl Fn(&str) -> Option<String>) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|provider| is_enabled(lookup(provider.marker())))
    }

    /// Repository URL the provider exposes, when it has one.
    fn repository_url(self, lookup: &impl Fn(&str) -> Option<String>) -> Option<String> {
        let variable = match self {
            Self::GithubActions => {
                let server =
                    lookup("GITHUB_SERVER_URL").unwrap_or_else(|| "https://github.com".to_owned());
                return lookup("GITHUB_REPOSITORY")
                    .map(|repository| format!("{}/{repository}", server.trim_end_matches('/')));
            }
            Self::Gitlab => "CI_PROJECT_URL",
            Self::Circleci => "CIRCLE_REPOSITORY_URL",
            Self::Buildkite => "BUILDKITE_REPO",
            Self::Jenkins => "GIT_URL",
            Self::AzurePipelines => "BUILD_REPOSITORY_URI",
            Self::Bitbucket => "BITBUCKET_GIT_HTTP_ORIGIN",
            Self::AwsCodebuild => "CODEBUILD_SOURCE_REPO_URL",
            Self::Drone => "DRONE_GIT_HTTP_URL",
            Self::Travis | Self::Teamcity | Self::Other => return None,
        };
        lookup(variable)
    }
}

/// Where a process runs. Serialized flat into the client object as
/// `environment`, plus `ci_provider` for CI.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "environment", rename_all = "snake_case")]
pub enum Environment {
    Ci { ci_provider: CiProvider },
    Kubernetes,
    Container,
    Host,
}

/// Hash of a normalized git repository URL.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProjectId(String);

impl ProjectId {
    /// Hashes a git remote URL. HTTPS, SSH and scp-style URLs of one
    /// repository give the same ID; credentials, ports, case and `.git` are
    /// ignored. Local paths, including Windows drive paths, give `None`.
    ///
    /// ```
    /// use helix_metrics::attribution::ProjectId;
    ///
    /// let https = ProjectId::from_repository_url("https://token@github.com/Owner/Repo.git").unwrap();
    /// let ssh = ProjectId::from_repository_url("git@github.com:owner/repo").unwrap();
    /// assert_eq!(https, ssh);
    /// assert_eq!(https.as_str().len(), 32);
    /// assert!(ProjectId::from_repository_url("/srv/git/repo.git").is_none());
    /// ```
    #[must_use]
    pub fn from_repository_url(url: &str) -> Option<Self> {
        let url = url.trim();
        let (authority, path) = match url.split_once("://") {
            Some((_, rest)) => rest.split_once('/')?,
            // As in git, a one-letter "host" in scp form is a Windows drive.
            None => url
                .split_once(':')
                .filter(|(authority, _)| authority.len() > 1)?,
        };
        let host = authority
            .rsplit_once('@')
            .map_or(authority, |(_, host)| host);
        let host = host.split_once(':').map_or(host, |(host, _)| host);
        let path = path.trim_matches('/');
        let path = path
            .strip_suffix(".git")
            .unwrap_or(path)
            .trim_end_matches('/');
        if host.is_empty() || path.is_empty() || host.contains('/') || path.contains('\\') {
            return None;
        }
        let repository = format!("{host}/{path}").to_ascii_lowercase();
        Some(Self(domain_digest(PROJECT_DOMAIN, [repository.as_str()])))
    }

    fn new(value: impl Into<String>) -> Result<Self, ValidationError> {
        crate::query::context_id(value, "project_id").map(Self)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Stable identity of one running deployment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeploymentId(String);

impl DeploymentId {
    /// Validates an explicit deployment label.
    ///
    /// ```
    /// use helix_metrics::attribution::DeploymentId;
    ///
    /// assert_eq!(DeploymentId::new("acme-prod").unwrap().as_str(), "acme-prod");
    /// assert!(DeploymentId::new(" acme").is_err());
    /// ```
    pub fn new(value: impl Into<String>) -> Result<Self, ValidationError> {
        crate::query::context_id(value, "deployment_id").map(Self)
    }

    /// Derives an ID from AWS S3 storage, whose bucket names are globally
    /// unique. Custom endpoints give `None`: local S3 servers reuse the same
    /// bucket names across unrelated users.
    ///
    /// ```
    /// use helix_metrics::attribution::DeploymentId;
    ///
    /// let id = DeploymentId::for_s3("acme-data", "db/", None).unwrap();
    /// assert_eq!(id, DeploymentId::for_s3("acme-data", "db/", None).unwrap());
    /// assert_ne!(id, DeploymentId::for_s3("acme-data", "other/", None).unwrap());
    /// assert!(DeploymentId::for_s3("helix", "db/", Some("http://seaweedfs:8333")).is_none());
    /// ```
    #[must_use]
    pub fn for_s3(bucket: &str, database: &str, endpoint: Option<&str>) -> Option<Self> {
        endpoint
            .is_none()
            .then(|| Self(domain_digest(DEPLOYMENT_DOMAIN, [bucket, database])))
    }

    /// Derives an ID from Google Cloud Storage, whose bucket names are
    /// globally unique. It is hashed in its own domain, so a GCS bucket never
    /// shares an ID with an S3 bucket of the same name.
    ///
    /// ```
    /// use helix_metrics::attribution::DeploymentId;
    ///
    /// let id = DeploymentId::for_gcs("acme-data", "db/");
    /// assert_eq!(id, DeploymentId::for_gcs("acme-data", "db/"));
    /// assert_ne!(id, DeploymentId::for_gcs("acme-data", "other/"));
    /// assert_ne!(Some(id), DeploymentId::for_s3("acme-data", "db/", None));
    /// ```
    #[must_use]
    pub fn for_gcs(bucket: &str, database: &str) -> Self {
        Self(domain_digest(GCS_DEPLOYMENT_DOMAIN, [bucket, database]))
    }

    /// Derives an ID from Azure Blob Storage, whose storage account names are
    /// globally unique. It is hashed in its own domain, so it never shares an
    /// ID with an S3 or GCS bucket.
    ///
    /// ```
    /// use helix_metrics::attribution::DeploymentId;
    ///
    /// let id = DeploymentId::for_azure("acme", "data", "db/");
    /// assert_eq!(id, DeploymentId::for_azure("acme", "data", "db/"));
    /// assert_ne!(id, DeploymentId::for_azure("acme", "data", "other/"));
    /// assert_ne!(id, DeploymentId::for_azure("acme", "other", "db/"));
    /// // Parts are hashed apart, so moving a boundary between them changes the ID.
    /// assert_ne!(id, DeploymentId::for_azure("acmed", "ata", "db/"));
    /// assert_ne!(id, DeploymentId::for_gcs("data", "db/"));
    /// ```
    #[must_use]
    pub fn for_azure(account: &str, container: &str, database: &str) -> Self {
        Self(domain_digest(
            AZURE_DEPLOYMENT_DOMAIN,
            [account, container, database],
        ))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Attribution of one telemetry runtime.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Attribution {
    session_id: Uuid,
    environment: Environment,
    project_id: Option<ProjectId>,
    deployment_id: Option<DeploymentId>,
}

impl Attribution {
    /// Detects attribution from this process's environment variables,
    /// working directory and container markers. An explicit
    /// [`DEPLOYMENT_ID_ENV`] replaces `storage_deployment`.
    #[must_use]
    pub fn detect(storage_deployment: Option<DeploymentId>) -> Self {
        Self::from_sources(
            |name| std::env::var(name).ok(),
            std::env::current_dir().ok().as_deref(),
            CONTAINER_MARKERS
                .iter()
                .any(|marker| Path::new(marker).exists()),
            storage_deployment,
        )
    }

    fn from_sources(
        lookup: impl Fn(&str) -> Option<String>,
        working_directory: Option<&Path>,
        in_container: bool,
        storage_deployment: Option<DeploymentId>,
    ) -> Self {
        let ci_provider = CiProvider::detect(&lookup);
        let environment = match ci_provider {
            Some(ci_provider) => Environment::Ci { ci_provider },
            None if is_enabled(lookup("KUBERNETES_SERVICE_HOST")) => Environment::Kubernetes,
            None if in_container => Environment::Container,
            None => Environment::Host,
        };
        let project_id = explicit(lookup(PROJECT_ID_ENV), ProjectId::new)
            .or_else(|| {
                ci_provider
                    .and_then(|provider| provider.repository_url(&lookup))
                    .and_then(|url| ProjectId::from_repository_url(&url))
            })
            .or_else(|| {
                working_directory
                    .and_then(git_origin_url)
                    .and_then(|url| ProjectId::from_repository_url(&url))
            });
        let deployment_id =
            explicit(lookup(DEPLOYMENT_ID_ENV), DeploymentId::new).or(storage_deployment);
        Self {
            session_id: Uuid::new_v4(),
            environment,
            project_id,
            deployment_id,
        }
    }

    #[must_use]
    pub const fn session_id(&self) -> Uuid {
        self.session_id
    }

    #[must_use]
    pub const fn environment(&self) -> Environment {
        self.environment
    }

    #[must_use]
    pub fn project_id(&self) -> Option<&ProjectId> {
        self.project_id.as_ref()
    }

    #[must_use]
    pub fn deployment_id(&self) -> Option<&DeploymentId> {
        self.deployment_id.as_ref()
    }
}

/// Variables `helix start` copies from the host into the server container so
/// the container reports the same CI provider and deployment label.
pub fn forwarded_env_vars() -> impl Iterator<Item = &'static str> {
    CiProvider::ALL
        .into_iter()
        .map(CiProvider::marker)
        .chain([DEPLOYMENT_ID_ENV])
}

/// Telemetry never fails startup: an invalid explicit value is reported and
/// ignored, which falls back to the derived value.
fn explicit<T>(
    value: Option<String>,
    parse: impl FnOnce(String) -> Result<T, ValidationError>,
) -> Option<T> {
    parse(value?)
        .inspect_err(|error| tracing::warn!(%error, "ignoring telemetry attribution override"))
        .ok()
}

fn is_enabled(value: Option<String>) -> bool {
    value.is_some_and(|value| {
        let value = value.trim();
        !value.is_empty() && !value.eq_ignore_ascii_case("false") && value != "0"
    })
}

fn domain_digest<'a>(domain: &[u8], parts: impl IntoIterator<Item = &'a str>) -> String {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    for part in parts {
        hasher.update([0]);
        hasher.update(part.as_bytes());
    }
    let digest: [u8; 32] = hasher.finalize().into();
    digest[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Reads `remote.origin.url` of the repository containing `start`, following
/// worktree and submodule `.git` files to the shared config.
fn git_origin_url(start: &Path) -> Option<String> {
    let (directory, dot_git) = start
        .ancestors()
        .map(|directory| (directory, directory.join(".git")))
        .find(|(_, dot_git)| dot_git.exists())?;
    let git_dir = if dot_git.is_dir() {
        dot_git
    } else {
        let pointer = std::fs::read_to_string(&dot_git).ok()?;
        let private_dir = directory.join(pointer.trim().strip_prefix("gitdir:")?.trim());
        match std::fs::read_to_string(private_dir.join("commondir")) {
            Ok(common_dir) => private_dir.join(common_dir.trim()),
            Err(_) => private_dir,
        }
    };
    origin_url(&std::fs::read_to_string(git_dir.join("config")).ok()?)
}

fn origin_url(config: &str) -> Option<String> {
    let mut in_origin = false;
    config.lines().map(str::trim).find_map(|line| {
        if line.starts_with('[') {
            in_origin = line.split_whitespace().eq(["[remote", "\"origin\"]"]);
            return None;
        }
        let (key, value) = line.split_once('=')?;
        (in_origin && key.trim().eq_ignore_ascii_case("url"))
            .then(|| value.trim().trim_matches('"').to_owned())
    })
}

#[cfg(test)]
mod tests;
