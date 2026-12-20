use prokrust_connector_databricks::{CAPABILITIES, CONNECTION_SCHEMA, Databricks};
use prokrust_connector_sdk::controller::{ControllerProvider, run};
use prokrust_connector_sdk::{Result, provider_config, serve_from_files, source_config};

const RELEASE: &str = match option_env!("PROKRUST_BUILD_VERSION") {
    Some(release) => release,
    None => env!("CARGO_PKG_VERSION"),
};

fn main() -> std::process::ExitCode {
    let controller = std::env::args_os()
        .nth(1)
        .is_some_and(|arg| arg == "controller");
    let component = if controller {
        "connector-controller"
    } else {
        "connector-runtime"
    };
    // A panic can contain source data. Report its location without serializing the payload.
    std::panic::set_hook(Box::new(move |info| {
        let mut event = serde_json::json!({
            "level": "error", "component": component, "provider": "databricks",
            "message": "Connector panicked", "location": info.location().map(ToString::to_string)
        });
        let trace = std::backtrace::Backtrace::capture();
        if trace.status() == std::backtrace::BacktraceStatus::Captured {
            event["backtrace"] = trace.to_string().into();
        }
        eprintln!("{event}");
    }));
    match start(controller) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!(
                "{}",
                serde_json::json!({
                    "level": "error", "component": component, "provider": "databricks",
                    "message": error.to_string(), "reason": error.reason()
                })
            );
            std::process::ExitCode::FAILURE
        }
    }
}

#[tokio::main]
async fn start(controller: bool) -> Result<()> {
    if controller {
        run(ControllerProvider {
            release: RELEASE,
            provider_id: "prokrust.ai/databricks",
            api_version: "sources.prokrust.ai/v1beta1",
            kind: "DatabricksConnection",
            plural: "databricksconnections",
            capabilities: CAPABILITIES,
            connection_schema: CONNECTION_SCHEMA,
        })
        .await
    } else {
        serve_from_files(
            Databricks::from_runtime(source_config()?, provider_config()?).await?,
            Databricks::schemas()?,
            RELEASE,
        )
        .await
    }
}
