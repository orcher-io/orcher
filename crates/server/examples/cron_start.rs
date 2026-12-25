//! Start a workflow with a cron schedule on an engine, and exit non-zero if
//! the engine refuses it. scripts/upgrade-test.sh runs it against each
//! release in a rolling upgrade: the stress harness starts no schedules, so
//! a migration that breaks an older engine's cron starts went unseen.
//!
//! ```bash
//! cargo run -p orcher-server --example cron_start -- http://127.0.0.1:7261 my-cron-run
//! ```

use orcher_proto::orcher::v1::workflow_service_client::WorkflowServiceClient;
use orcher_proto::orcher::v1::StartWorkflowRequest;

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let (Some(url), Some(workflow_id)) = (args.next(), args.next()) else {
        eprintln!("usage: cron_start URL WORKFLOW_ID");
        std::process::exit(2);
    };
    let mut client = match WorkflowServiceClient::connect(url.clone()).await {
        Ok(client) => client,
        Err(e) => {
            eprintln!("cron_start: could not connect to {url}: {e}");
            std::process::exit(1);
        }
    };
    let request = StartWorkflowRequest {
        workflow_id: workflow_id.clone(),
        workflow_type: "upgrade-cron".to_string(),
        task_queue: "upgrade-cron".to_string(),
        namespace: "default".to_string(),
        input: b"{}".to_vec(),
        // Once a year, so no run is due while the test runs.
        cron_schedule: "0 9 1 1 *".to_string(),
        ..Default::default()
    };
    match client.start_workflow(request).await {
        Ok(_) => println!("cron_start: started {workflow_id} on {url}"),
        Err(status) => {
            eprintln!(
                "cron_start: {url} refused {workflow_id}: {:?} {}",
                status.code(),
                status.message()
            );
            std::process::exit(1);
        }
    }
}
