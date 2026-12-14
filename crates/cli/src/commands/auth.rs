use crate::cloud::model::{Named as _, Workspace};
use crate::errors::CliError;
use crate::output::{self, table, Step};
use crate::{
    cloud::{CloudClient, HttpError, SessionCredentials},
    host_actions,
    metrics_sender::{load_metrics_config, save_metrics_config},
    prompts, AuthAction, LoginAction,
};
use eyre::{eyre, Result, WrapErr as _};
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader},
    net::{TcpListener, TcpStream},
    task::JoinSet,
    time::{sleep, timeout, Duration},
};

const LOGIN_TIMEOUT: Duration = Duration::from_secs(5 * 60);
/// Registered with WorkOS as `http://localhost:8765/callback`; another port
/// would be refused at the authorize step.
const LOGIN_CALLBACK_PORT: u16 = 8765;
/// WorkOS locks a pending verification after three wrong codes.
const MAX_VERIFICATION_ATTEMPTS: u32 = 3;
/// How long a connection to the callback port may stay silent before it is
/// closed. Browsers open idle preconnect sockets and may send the redirect on one.
const CALLBACK_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// How much of a request to the callback port is read. Cookies for `localhost`
/// are shared across ports, so this has to fit a developer's whole collection.
const MAX_CALLBACK_REQUEST: u64 = 1024 * 1024;
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartLoginResponse {
    url: String,
    session_id: String,
}

/// The reply shared by code exchange, password sign-in and email verification,
/// as sent: every field is optional on the wire. [`AuthStep`] is what it means.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct AuthResponse {
    access_token: String,
    refresh_token: String,
    #[serde(deserialize_with = "crate::cloud::deserialize_i64")]
    expires_at: i64,
    email: String,
    email_verification_required: bool,
    sso_required: bool,
    /// Sent by password sign-in; browser logins fill in the one they started.
    session_id: String,
}

/// A browser sign-in, which the server resolves to an authorize URL.
#[derive(Debug, Clone, PartialEq, Eq)]
enum BrowserLogin {
    Github,
    Google,
    Microsoft,
    Sso { email: String },
}

impl BrowserLogin {
    /// The body of `POST /v1/auth/login:start`.
    fn start_body(&self, redirect_uri: &str) -> Value {
        match self {
            Self::Github => {
                json!({"redirectUri": redirect_uri, "provider": "AUTH_PROVIDER_GITHUB"})
            }
            Self::Google => {
                json!({"redirectUri": redirect_uri, "provider": "AUTH_PROVIDER_GOOGLE"})
            }
            Self::Microsoft => {
                json!({"redirectUri": redirect_uri, "provider": "AUTH_PROVIDER_MICROSOFT"})
            }
            Self::Sso { email } => {
                json!({"redirectUri": redirect_uri, "provider": "AUTH_PROVIDER_SSO", "email": email})
            }
        }
    }
}

/// A login with everything it needs from the command line and prompts.
/// Deliberately not `Debug`: it can hold a password.
enum LoginMethod {
    Browser(BrowserLogin),
    Password { email: String, password: String },
}

/// What a login has to do next, parsed from an [`AuthResponse`].
#[derive(Debug, PartialEq, Eq)]
enum AuthStep {
    /// The login is complete.
    Session(SessionCredentials),
    /// Submit the code emailed to `email` under `session_id`.
    VerifyEmail { session_id: String, email: String },
    /// The email's company only allows its own identity provider.
    SsoRequired { email: String },
}

impl TryFrom<AuthResponse> for AuthStep {
    type Error = eyre::Report;

    fn try_from(response: AuthResponse) -> Result<Self> {
        if response.sso_required {
            if response.email.trim().is_empty() {
                return Err(eyre!(
                    "the login response required single sign-on without naming an email"
                ));
            }
            return Ok(Self::SsoRequired {
                email: response.email,
            });
        }
        if response.email_verification_required {
            if response.session_id.is_empty() {
                return Err(eyre!(
                    "the login response required email verification without a session"
                ));
            }
            return Ok(Self::VerifyEmail {
                session_id: response.session_id,
                email: response.email,
            });
        }
        let session = SessionCredentials {
            access_token: response.access_token,
            refresh_token: response.refresh_token,
            expires_at: response.expires_at,
            email: response.email,
        };
        session
            .validate()
            .wrap_err("the login response did not include a complete session")?;
        Ok(Self::Session(session))
    }
}

/// The person and machine at the other end of a login, kept apart from the
/// protocol so tests can drive every flow without a browser or a terminal.
trait LoginHost {
    /// Binds the loopback port the identity provider redirects to.
    async fn callback_listener(&mut self) -> Result<TcpListener>;
    /// Sends the person to the identity provider's authorize `url`.
    fn open_browser(&mut self, url: &str);
    /// Asks for an email address.
    fn email(&mut self, label: &str) -> Result<String>;
    /// Asks for the account password, exactly as typed.
    fn password(&mut self) -> Result<String>;
    /// Asks for the verification code emailed to `email`.
    fn verification_code(&mut self, email: &str) -> Result<String>;
}

struct TerminalHost;

impl LoginHost for TerminalHost {
    async fn callback_listener(&mut self) -> Result<TcpListener> {
        bind_callback(LOGIN_CALLBACK_PORT).await
    }

    fn open_browser(&mut self, url: &str) {
        // Printed first so a launcher that fails quietly still leaves a way in.
        output::essential(&format!(
            "Opening your browser. If it does not open, visit:\n{url}"
        ));
        if host_actions::open_url(url).is_err() {
            output::essential("Could not open a browser. Visit the URL above to log in.");
        }
    }

    fn email(&mut self, label: &str) -> Result<String> {
        prompts::email(label)
    }

    fn password(&mut self) -> Result<String> {
        prompts::password("Password")
    }

    fn verification_code(&mut self, email: &str) -> Result<String> {
        prompts::input_required(&format!("Verification code sent to {email}"))
    }
}

async fn bind_callback(port: u16) -> Result<TcpListener> {
    TcpListener::bind(("127.0.0.1", port))
        .await
        .wrap_err_with(|| format!("bind the WorkOS callback listener on port {port}"))
}

pub async fn run(action: AuthAction) -> Result<()> {
    match action {
        AuthAction::Login { method } => login(method).await,
        AuthAction::Status => status().await,
        AuthAction::Logout => logout().await,
    }
}

async fn login(action: Option<LoginAction>) -> Result<()> {
    if !prompts::is_interactive() {
        return Err(CliError::new("logging in needs an interactive terminal")
            .with_hint("run `helix auth login` in a terminal; the CLI never logs in with API keys")
            .into());
    }
    output::intro("Log in to Helix Cloud");
    let client = CloudClient::new()?;
    let action = action.map_or_else(prompts::select_login_action, Ok)?;
    let method = login_method(action, &client, &mut TerminalHost)?;
    let credentials = authenticate(&client, method, &mut TerminalHost).await?;
    client.store_session(&credentials)?;

    let mut metrics = load_metrics_config()?;
    metrics.user_id = None;
    save_metrics_config(&metrics)?;
    output::remark(&format!(
        "Session stored at {}",
        client.credentials_path().display()
    ));
    output::outro(&format!("Logged in as {}", credentials.email));
    output::emit(&json!({"email": credentials.email}), |_| Ok(()))
}

/// The method `action` names, asking for whatever the command line left out.
///
/// Refuses a password login before asking for the password when the server is
/// not reached over a protected connection.
fn login_method(
    action: LoginAction,
    client: &CloudClient,
    host: &mut impl LoginHost,
) -> Result<LoginMethod> {
    Ok(match action {
        LoginAction::Github => LoginMethod::Browser(BrowserLogin::Github),
        LoginAction::Google => LoginMethod::Browser(BrowserLogin::Google),
        LoginAction::Microsoft => LoginMethod::Browser(BrowserLogin::Microsoft),
        LoginAction::Sso { email } => LoginMethod::Browser(BrowserLogin::Sso {
            email: email.map_or_else(|| host.email("Work email"), Ok)?,
        }),
        LoginAction::Password { email } => {
            if !client.has_secure_transport() {
                return Err(CliError::new(
                    "refusing to send a password over an unencrypted connection",
                )
                .with_hint(
                    "use an https:// CLOUD_AUTHORITY, or a browser method such as \
                             `helix auth login sso`",
                )
                .into());
            }
            LoginMethod::Password {
                email: email.map_or_else(|| host.email("Email"), Ok)?,
                password: host.password()?,
            }
        }
    })
}

/// Runs `method` to a session, following each step the server asks for. When
/// the email must use single sign-on, continues once through its identity
/// provider, the way the web login does.
///
/// A loop rather than recursion because recursive `async fn`s need boxing. It
/// ends because a login signs in at most twice (`SsoRequired` during single
/// sign-on is an error), and [`verify_email`] asks a bounded number of times and
/// never returns another [`AuthStep::VerifyEmail`].
async fn authenticate(
    client: &CloudClient,
    mut method: LoginMethod,
    host: &mut impl LoginHost,
) -> Result<SessionCredentials> {
    let mut step = sign_in(client, &method, host).await?;
    loop {
        step = match step {
            AuthStep::Session(session) => return Ok(session),
            AuthStep::VerifyEmail { session_id, email } => {
                verify_email(client, &session_id, &email, host).await?
            }
            AuthStep::SsoRequired { email }
                if matches!(method, LoginMethod::Browser(BrowserLogin::Sso { .. })) =>
            {
                return Err(CliError::new(format!(
                    "{email} must sign in with single sign-on, which did not complete"
                ))
                .with_hint("ask your workspace admin to check the single sign-on connection")
                .into());
            }
            AuthStep::SsoRequired { email } => {
                // Essential: a second browser tab is about to open.
                output::essential(&format!(
                    "{email} signs in with single sign-on; continuing through your company's identity provider"
                ));
                method = LoginMethod::Browser(BrowserLogin::Sso { email });
                sign_in(client, &method, host).await?
            }
        };
    }
}

/// One sign-in attempt, up to the first step the server answers with.
async fn sign_in(
    client: &CloudClient,
    method: &LoginMethod,
    host: &mut impl LoginHost,
) -> Result<AuthStep> {
    let response = match method {
        LoginMethod::Browser(login) => browser_sign_in(client, login, host).await?,
        LoginMethod::Password { email, password } => {
            password_sign_in(client, email, password).await?
        }
    };
    response.try_into()
}

/// POSTs a sign-in the server has to check, behind a spinner because it can take
/// a while. "Checked" rather than "signed in": more steps may follow.
async fn check_sign_in(
    client: &CloudClient,
    path: &str,
    body: Value,
    action: &str,
) -> Result<Value> {
    let mut checking = Step::with_messages("Checking the sign-in", "Sign-in checked");
    checking.start();
    let response = client.public_post(path, body, action).await;
    match &response {
        Ok(_) => checking.done(),
        Err(_) => checking.fail(),
    }
    response
}

/// What a failed login request said, fit for one terminal line, or `fallback`
/// when the reply carried no message.
fn server_message(http: &HttpError, fallback: &str) -> String {
    let message = http.message.replace(char::is_control, "");
    if message.trim().is_empty() {
        fallback.to_owned()
    } else {
        message
    }
}

/// Signs in through the browser and exchanges the returned code.
async fn browser_sign_in(
    client: &CloudClient,
    login: &BrowserLogin,
    host: &mut impl LoginHost,
) -> Result<AuthResponse> {
    let listener = host.callback_listener().await?;
    let redirect_uri = format!(
        "http://localhost:{}/callback",
        listener.local_addr()?.port()
    );
    let started: StartLoginResponse = serde_json::from_value(
        client
            .public_post(
                "/v1/auth/login:start",
                login.start_body(&redirect_uri),
                "start WorkOS login",
            )
            .await?,
    )?;
    let state = reqwest::Url::parse(&started.url)?
        .query_pairs()
        .find_map(|(key, value)| (key == "state").then(|| value.into_owned()))
        .filter(|state| !state.is_empty())
        .ok_or_else(|| eyre!("the login URL did not include a state"))?;

    host.open_browser(&started.url);
    // The redirect only says the browser finished; the exchange decides the rest.
    let mut waiting = Step::with_messages("Waiting for the browser", "The browser responded");
    waiting.start();
    let callback = timeout(
        LOGIN_TIMEOUT,
        receive_callback(listener, &state, || {
            waiting.println(
                "A sign-in error reached the CLI but does not match this login, so it was \
                 ignored. If your browser shows a failed sign-in, press Ctrl+C and log in again.",
            );
        }),
    )
    .await;
    let code = match callback {
        Ok(Ok(code)) => {
            waiting.done();
            code
        }
        Ok(Err(error)) => {
            waiting.fail();
            return Err(error);
        }
        Err(_) => {
            waiting.fail();
            return Err(CliError::new("the browser login timed out")
                .with_hint("run `helix auth login` again and finish within 5 minutes")
                .into());
        }
    };
    let response: AuthResponse = serde_json::from_value(
        check_sign_in(
            client,
            "/v1/auth/exchange",
            json!({"sessionId": started.session_id, "code": code, "state": state}),
            "exchange WorkOS authorization code",
        )
        .await?,
    )?;
    Ok(AuthResponse {
        session_id: started.session_id,
        ..response
    })
}

async fn password_sign_in(
    client: &CloudClient,
    email: &str,
    password: &str,
) -> Result<AuthResponse> {
    let response = check_sign_in(
        client,
        "/v1/auth/password:sign-in",
        json!({"email": email, "password": password}),
        "sign in with password",
    )
    .await;
    let value = response.map_err(|error| -> eyre::Report {
        match error.downcast_ref::<HttpError>() {
            Some(http) if http.status == StatusCode::UNAUTHORIZED => {
                CliError::new(server_message(http, "the sign-in was rejected"))
                    .with_hint(
                        "sign up or reset your password at https://helix-db.com/login, \
                         or run `helix auth login` to pick another method",
                    )
                    .into()
            }
            _ => error,
        }
    })?;
    Ok(serde_json::from_value(value)?)
}

/// Asks for the emailed code until the server takes it. A wrong code (HTTP 400),
/// an outage (HTTP 503) and a request that got no answer all leave the pending
/// sign-in usable, so only those ask again; anything else means the login has to
/// start over.
///
/// Never returns [`AuthStep::VerifyEmail`]: a server asking again after taking a
/// code is an error, which is what keeps [`authenticate`] from looping.
async fn verify_email(
    client: &CloudClient,
    session_id: &str,
    email: &str,
    host: &mut impl LoginHost,
) -> Result<AuthStep> {
    let mut attempt = 1;
    loop {
        let code = host.verification_code(email)?;
        let response = check_sign_in(
            client,
            "/v1/auth/verify-email",
            json!({"sessionId": session_id, "code": code.trim()}),
            "verify WorkOS email",
        )
        .await;
        let error = match response {
            Ok(value) => {
                return match serde_json::from_value::<AuthResponse>(value)?.try_into()? {
                    AuthStep::VerifyEmail { .. } => Err(eyre!(
                        "the server asked for email verification again after taking the code"
                    )),
                    step => Ok(step),
                };
            }
            Err(error) => error,
        };
        let http = error.downcast_ref::<HttpError>();
        let can_retry = http.map_or_else(
            || error.downcast_ref::<reqwest::Error>().is_some(),
            |http| {
                matches!(
                    http.status,
                    StatusCode::BAD_REQUEST | StatusCode::SERVICE_UNAVAILABLE
                )
            },
        );
        if attempt >= MAX_VERIFICATION_ATTEMPTS || !can_retry {
            return Err(match http {
                Some(http) => CliError::new(server_message(http, "email verification failed"))
                    .with_hint(
                        "email verification did not finish; run `helix auth login` to start over",
                    )
                    .into(),
                None => error,
            });
        }
        // Essential: without it the code prompt repeats for no visible reason.
        output::essential(&http.map_or_else(
            || "Could not reach Helix Cloud; try the code again".to_owned(),
            |http| server_message(http, "That did not work; try the code again"),
        ));
        attempt += 1;
    }
}

/// What one connection to the callback port turned out to be.
enum Callback {
    /// Not this login's redirect.
    Stray,
    /// A provider error without this login's `state`. It cannot end the login,
    /// because any web page can send one, but a provider that dropped `state`
    /// from its errors would otherwise leave the person waiting.
    UnmatchedError,
    /// This login's redirect: its code, or why there is none.
    Redirect(Result<String>),
}

/// Waits for the identity provider's redirect and returns its code.
///
/// Only a request to `/callback` carrying the `state` from the authorize URL
/// counts. Everything else is answered and ignored, and each connection has its
/// own task, so a favicon request, an idle preconnect or another web page reaching
/// this port can neither end the login nor hold it up. `on_unmatched_error` runs
/// the first time an error arrives without the right `state`; it gets no text from
/// the request because any web page could have written it.
async fn receive_callback(
    listener: TcpListener,
    state: &str,
    mut on_unmatched_error: impl FnMut(),
) -> Result<String> {
    let mut connections = JoinSet::new();
    let mut warned = false;
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    connections.spawn(answer_callback(stream, state.to_owned()));
                }
                // A client that left before the accept, or no free descriptors.
                // Neither says anything about this login, which `LOGIN_TIMEOUT`
                // still ends.
                Err(_) => sleep(ACCEPT_RETRY_DELAY).await,
            },
            Some(answered) = connections.join_next() => match answered {
                Ok(Callback::Redirect(result)) => return result,
                Ok(Callback::UnmatchedError) if !warned => {
                    warned = true;
                    on_unmatched_error();
                }
                Ok(_) | Err(_) => {}
            },
        }
    }
}

/// Reads one request from the callback port, answers it, and says what it was.
async fn answer_callback(mut stream: TcpStream, state: String) -> Callback {
    let mut request = BufReader::new((&mut stream).take(MAX_CALLBACK_REQUEST));
    // Only this line is parsed: cookies shared with other `localhost` services
    // need not be UTF-8, and must not make a real redirect look stray.
    let mut request_line = Vec::new();
    let Ok(Ok(_)) = timeout(
        CALLBACK_READ_TIMEOUT,
        request.read_until(b'\n', &mut request_line),
    )
    .await
    else {
        return Callback::Stray;
    };
    // Closing with unread bytes would reset the connection, and could cost the
    // browser the reply.
    let _ = timeout(CALLBACK_READ_TIMEOUT, async {
        let mut header = Vec::new();
        while request
            .read_until(b'\n', &mut header)
            .await
            .is_ok_and(|read| read > 0)
            && !header.trim_ascii().is_empty()
        {
            header.clear();
        }
    })
    .await;

    let url = std::str::from_utf8(&request_line)
        .ok()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|target| reqwest::Url::parse(&format!("http://127.0.0.1{target}")).ok())
        .filter(|url| url.path() == "/callback");
    let param = |name: &str| {
        url.as_ref()?
            .query_pairs()
            .find_map(|(key, value)| (key == name).then(|| value.into_owned()))
            .filter(|value| !value.is_empty())
    };
    let callback = if param("state").as_deref() == Some(state.as_str()) {
        Callback::Redirect(match (param("code"), param("error")) {
            (_, Some(error)) => Err(CliError::new(format!(
                "the identity provider refused the login: {}",
                param("error_description")
                    .unwrap_or(error)
                    .replace(char::is_control, "")
            ))
            .with_hint("run `helix auth login` to try again or pick another method")
            .into()),
            (Some(code), None) => Ok(code),
            (None, None) => Err(eyre!("WorkOS callback did not contain a code")),
        })
    } else if param("error").is_some() {
        Callback::UnmatchedError
    } else {
        Callback::Stray
    };
    let (status, body) = match &callback {
        Callback::Stray => ("404 Not Found", "Not a pending Helix CLI login."),
        Callback::UnmatchedError => (
            "404 Not Found",
            "This sign-in failed, but the error does not match the pending Helix CLI login. \
             Return to the terminal and log in again.",
        ),
        Callback::Redirect(Ok(_)) => (
            "200 OK",
            "Helix CLI received the sign-in. Return to the terminal.",
        ),
        Callback::Redirect(Err(_)) => (
            "400 Bad Request",
            "Helix CLI login failed. Return to the terminal.",
        ),
    };
    // The login's outcome does not depend on the browser reading this.
    let _ = stream
        .write_all(
            format!(
                "HTTP/1.1 {status}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await;
    let _ = stream.shutdown().await;
    callback
}

/// The logged-in account and its workspaces. Listing the workspaces also
/// proves the session is still accepted.
async fn status() -> Result<()> {
    let client = require_auth().await?;
    let email = client.load_session()?.email;
    let workspaces: Vec<Workspace> = client
        .list("/v1/workspaces", &[], "workspaces", "list workspaces")
        .await?;
    let summary = json!({
        "email": email,
        "workspaces": workspaces
            .iter()
            .map(|workspace| json!({"id": workspace.id, "name": workspace.label()}))
            .collect::<Vec<_>>(),
    });
    output::emit(&summary, |_| {
        print!("{}", status_view(&email, &workspaces));
        Ok(())
    })
}

/// `auth status` for a person: the account, then one workspace per line by name,
/// since an account can belong to enough of them to wrap a single line.
fn status_view(email: &str, workspaces: &[Workspace]) -> String {
    let count = match workspaces.len() {
        0 => "none".to_owned(),
        count => count.to_string(),
    };
    let details = table::key_values(&[("Email", email.to_owned()), ("Workspaces", count)]);
    if workspaces.is_empty() {
        return details;
    }
    let mut sorted: Vec<&Workspace> = workspaces.iter().collect();
    sorted.sort_by_key(|workspace| workspace.label().to_lowercase());
    let mut rows = table::Table::new(["NAME", "ID"]);
    for workspace in sorted {
        rows.row([workspace.label(), workspace.id.as_str()]);
    }
    format!("{details}\n{}", rows.render())
}

async fn logout() -> Result<()> {
    let client = CloudClient::new()?;
    if client.load_session().is_ok()
        && let Err(error) = client
            .post("/v1/auth/logout", json!({}), "revoke WorkOS session")
            .await
    {
        output::warning(&format!("Could not revoke the remote session: {error}"));
    }
    client.remove_session()?;
    output::success("Logged out of Helix Cloud");
    output::emit(&json!({"loggedOut": true}), |_| Ok(()))
}

/// A client with a stored session, or an error pointing at `helix auth login`.
pub async fn require_auth() -> Result<CloudClient> {
    let client = CloudClient::new()?;
    client.load_session().map_err(|error| -> eyre::Report {
        CliError::new("not logged in to Helix Cloud")
            .with_caused_by(error.to_string())
            .with_hint("run `helix auth login`")
            .into()
    })?;
    Ok(client)
}

#[cfg(test)]
mod tests;
