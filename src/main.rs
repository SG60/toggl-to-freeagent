use anyhow::Context;
use chrono::{DateTime, Utc};
use config::ConfigError;
use dotenv::dotenv;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration as StdDuration;
use tokio_cron_scheduler::{Job, JobScheduler};
use tracing::{error, info, instrument, trace};

// --- Data Structures ---

// Toggl Structs

/// Represents a project in Toggl
#[derive(Debug, Deserialize)]
struct TogglProject {
    id: u64,
    name: String,
}

/// Represents a Time Entry from Toggl's API (v9)
#[derive(Deserialize)]
struct TogglTimeEntry {
    description: Option<String>,
    start: DateTime<Utc>,
    duration: i64,
    project_id: Option<u64>,
}

// FreeAgent Structs

#[derive(Deserialize, Debug)]
struct FreeAgentProjectsResponse {
    projects: Vec<FreeAgentProject>,
}

#[derive(Deserialize, Debug)]
struct FreeAgentProject {
    url: String,
    name: String,
    status: String,
}

#[derive(Serialize, Debug)]
struct FreeAgentTimeslipPayload {
    timeslip: FreeAgentTimeslip,
}

#[derive(Serialize, Debug)]
struct FreeAgentTimeslip {
    project: String,
    task: String,
    user: String,
    dated_on: String, // YYYY-MM-DD
    hours: String,    // FreeAgent prefers string decimals, e.g., "1.5"
    comment: String,
}

// --- Toggl API Clients ---

async fn get_toggl_projects(
    client: &Client,
    workspace_id: u64,
    toggl_api_token: &str,
) -> Result<Vec<TogglProject>, reqwest::Error> {
    let url = format!(
        "https://api.track.toggl.com/api/v9/workspaces/{}/projects",
        workspace_id
    );

    client
        .get(&url)
        .basic_auth(toggl_api_token, Some("api_token"))
        .send()
        .await?
        .error_for_status()?
        .json::<Vec<TogglProject>>()
        .await
}

async fn get_toggl_time_entries(
    client: &Client,
    start_date: DateTime<Utc>,
    toggl_api_token: &str,
) -> Result<Vec<TogglTimeEntry>, reqwest::Error> {
    let url = format!(
        "https://api.track.toggl.com/api/v9/me/time_entries?start_date={}",
        start_date.to_rfc3339()
    );

    client
        .get(&url)
        .basic_auth(toggl_api_token, Some("api_token"))
        .send()
        .await?
        .error_for_status()?
        .json::<Vec<TogglTimeEntry>>()
        .await
}

// --- FreeAgent API Clients ---

async fn get_freeagent_projects(
    client: &Client,
    freeagent_bearer_token: &str,
) -> Result<Vec<FreeAgentProject>, reqwest::Error> {
    let url = "https://api.freeagent.com/v2/projects";

    let response = client
        .get(url)
        .bearer_auth(freeagent_bearer_token)
        .header("Accept", "application/json")
        .send()
        .await?
        .error_for_status()?
        .json::<FreeAgentProjectsResponse>()
        .await?;

    Ok(response.projects)
}

async fn create_freeagent_timeslip(
    client: &Client,
    payload: &FreeAgentTimeslipPayload,
    freeagent_bearer_token: &str,
) -> Result<(), reqwest::Error> {
    let url = "https://api.freeagent.com/v2/timeslips";

    client
        .post(url)
        .bearer_auth(freeagent_bearer_token)
        .header("Accept", "application/json")
        .json(payload)
        .send()
        .await?
        .error_for_status()?;

    Ok(())
}

// --- Main Execution ---
#[instrument(skip(toggl_api_token, freeagent_bearer_token))]
async fn run_sync_task(
    toggl_api_token: &str,
    toggl_workspace_id: u64,
    freeagent_default_task_url: &str,
    freeagent_default_user_url: &str,
    freeagent_bearer_token: &str,
) -> anyhow::Result<()> {
    let client = Client::new();

    println!("Fetching Toggl projects...");
    let toggl_projects = get_toggl_projects(&client, toggl_workspace_id, toggl_api_token).await?;

    println!("Fetching FreeAgent projects...");
    let fa_projects = get_freeagent_projects(&client, freeagent_bearer_token).await?;

    // 1. Build a map of "Active" FreeAgent projects by name
    let mut active_fa_projects: HashMap<String, String> = HashMap::new();
    for project in fa_projects {
        if project.status == "Active" {
            active_fa_projects.insert(project.name.clone(), project.url.clone());
        }
    }

    // 2. Map Toggl Project IDs to FreeAgent Project URLs
    let mut toggl_to_fa_map: HashMap<u64, String> = HashMap::new();
    for tp in toggl_projects {
        if let Some(fa_url) = active_fa_projects.get(&tp.name) {
            toggl_to_fa_map.insert(tp.id, fa_url.clone());
        }
    }

    println!("Found {} matching Active projects.", toggl_to_fa_map.len());

    // 3. Fetch recent Toggl Time Entries (e.g., from the last 7 days)
    let start_date = Utc::now() - chrono::Duration::days(7);
    println!("Fetching Toggl time entries since {}...", start_date);
    let entries = get_toggl_time_entries(&client, start_date, toggl_api_token).await?;

    // 4. Sync valid entries to FreeAgent
    for entry in entries {
        // Skip entries that are currently running (duration < 0) or have no project
        if entry.duration <= 0 {
            continue;
        }

        let project_id = match entry.project_id {
            Some(id) => id,
            None => continue,
        };

        // Check if this project matches an ACTIVE FreeAgent project
        if let Some(fa_project_url) = toggl_to_fa_map.get(&project_id) {
            let hours = entry.duration as f64 / 3600.0;
            let date_str = entry.start.format("%Y-%m-%d").to_string();
            let comment = entry
                .description
                .unwrap_or_else(|| "No description".to_string());

            println!(
                "Syncing: {} ({} hours) to project {}",
                comment, hours, fa_project_url
            );

            let payload = FreeAgentTimeslipPayload {
                timeslip: FreeAgentTimeslip {
                    project: fa_project_url.clone(),
                    task: freeagent_default_task_url.to_string(),
                    user: freeagent_default_user_url.to_string(),
                    dated_on: date_str,
                    hours: format!("{:.2}", hours),
                    comment,
                },
            };

            create_freeagent_timeslip(&client, &payload, freeagent_bearer_token).await?;
        }
    }

    println!("Sync complete!");
    Ok(())
}

#[derive(Debug, Deserialize)]
struct Settings {
    toggl_api_token: String,
    toggl_workspace_id: u64,
    /// Freeagent oauth bearer token
    freeagent_api_token: String,

    // Freeagent API requires a user and a task for timeslips
    #[serde(default = "default_freeagent_user_url")]
    freeagent_default_user_url: String,
    #[serde(default = "default_freeagent_task_url")]
    freeagent_default_task_url: String,

    #[serde(default = "default_schedule_string")]
    sync_schedule: String,
}
// Defaults for various fields.
fn default_freeagent_user_url() -> String {
    "https://api.freeagent.com/v2/users/1".to_string()
}
fn default_freeagent_task_url() -> String {
    "https://api.freeagent.com/v2/tasks/2".to_string()
}
fn default_schedule_string() -> String {
    // Cron format:
    // sec   min   hour   day of month   month   day of week
    // *     *     *      *              *       *
    //
    // 20 past every hour
    "0 20 * * * *".to_string()
}
impl Settings {
    /// Get a new instance of Settings from the environment or config file.
    fn new() -> Result<Self, ConfigError> {
        let settings = config::Config::builder()
            // Add in `./settings.toml` (other extensions allowed as well)
            .add_source(config::File::with_name("settings").required(false))
            // Add in settings from the environment (with a prefix of TOGGL2FREEAGENT)
            // Eg.. `TOGGL2FREEAGENT_DEBUG=1 ./target/app` would set the `debug` key
            .add_source(config::Environment::with_prefix("TOGGL2FREEAGENT"))
            .build()
            .unwrap();

        settings.try_deserialize()
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // load env file into the environment if it exists
    dotenv().ok();

    // initialise tracing
    opentelemetry_tracing_utils::set_up_logging().expect("Tracing setup should work");

    // Get configuration settings
    let settings = Settings::new().context("settings should exist")?;
    info!("settings loaded");

    // Print out our settings. NOTE: Contains sensitive stuff.
    trace!("{settings:?}");

    // Run immediately on startup
    if let Err(e) = run_sync_task(
        &settings.toggl_api_token,
        settings.toggl_workspace_id,
        &settings.freeagent_default_task_url,
        &settings.freeagent_default_user_url,
        &settings.freeagent_api_token,
    )
    .await
    {
        error!("Error during initial sync: {}", e);
    }

    let sched = JobScheduler::new().await?;

    info!(
        sync_schedule = settings.sync_schedule,
        "Setting up sync schedule"
    );

    sched
        .add(Job::new_async(
            settings.sync_schedule,
            move |uuid, mut l| {
                Box::pin({
                    let toggl_api_token = settings.toggl_api_token.clone();
                    let toggl_workspace_id = settings.toggl_workspace_id.clone();
                    let freeagent_default_task_url = settings.freeagent_default_task_url.clone();
                    let freeagent_default_user_url = settings.freeagent_default_user_url.clone();
                    let freeagent_api_token = settings.freeagent_api_token.clone();
                    async move {
                        info!("Starting scheduled sync...");
                        if let Err(e) = run_sync_task(
                            &toggl_api_token,
                            toggl_workspace_id,
                            &freeagent_default_task_url,
                            &freeagent_default_user_url,
                            &freeagent_api_token,
                        )
                        .await
                        {
                            error!("Error during scheduled sync: {}", e);
                        }
                        info!("Scheduled sync finished.");

                        // Query the next execution time for this job
                        let next_tick = l.next_tick_for_job(uuid).await;
                        if let Ok(Some(ts)) = next_tick {
                            info!("Next time for job is {:?}", ts);
                        } else {
                            info!("Could not get next tick for job");
                        }
                    }
                })
            },
        )?)
        .await?;

    sched.start().await?;

    info!("Scheduler started.");

    // Keep the main thread alive
    loop {
        tokio::time::sleep(StdDuration::from_secs(100)).await;
    }
}

#[cfg(test)]
mod tests {}
