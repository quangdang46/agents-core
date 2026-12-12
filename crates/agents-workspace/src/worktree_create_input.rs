//! Pure worktree create request builder
//! (`packages/cli/src/commands/worktree/create-input.ts`).

use serde_json::Value;

fn err(code: &str, message: &str, details: Option<&str>) -> Value {
    match details {
        Some(d) => serde_json::json!({"code":code,"message":message,"details":d}),
        None => serde_json::json!({"code":code,"message":message}),
    }
}

pub fn build_create_worktree_request(options: &Value, cwd: &str) -> Result<Value, Value> {
    let mode = options.get("mode").and_then(|v| v.as_str());
    let Some(mode) = mode else {
        return Err(err(
            "MISSING_MODE",
            "--mode is required",
            Some("Expected one of: branch-off, checkout-branch, checkout-pr"),
        ));
    };
    match mode {
        "branch-off" => {
            let new_branch = options.get("newBranch").and_then(|v| v.as_str());
            let Some(new_branch) = new_branch else {
                return Err(err(
                    "MISSING_NEW_BRANCH",
                    "--new-branch is required for --mode branch-off",
                    None,
                ));
            };
            let mut out = serde_json::json!({
                "cwd": cwd,
                "worktreeSlug": new_branch,
                "action": "branch-off",
            });
            if let Some(base) = options.get("base").and_then(|v| v.as_str()) {
                out.as_object_mut()
                    .unwrap()
                    .insert("refName".to_string(), Value::String(base.to_string()));
            }
            Ok(out)
        }
        "checkout-branch" => {
            let branch = options.get("branch").and_then(|v| v.as_str());
            let Some(branch) = branch else {
                return Err(err(
                    "MISSING_BRANCH",
                    "--branch is required for --mode checkout-branch",
                    None,
                ));
            };
            Ok(serde_json::json!({"cwd": cwd, "action":"checkout", "refName": branch}))
        }
        "checkout-pr" => {
            let pr = options.get("prNumber");
            let pr_str = match pr {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.as_str()),
                Some(Value::Number(_n)) => None, // accept numeric too via string form below
                _ => None,
            };
            if pr_str == Some("") || (pr.is_none() || pr == Some(&Value::Null)) {
                return Err(err(
                    "MISSING_PR_NUMBER",
                    "--pr-number is required for --mode checkout-pr",
                    None,
                ));
            }
            let pr_number: Option<i64> = match pr {
                Some(Value::Number(n)) => n.as_i64(),
                Some(Value::String(s)) => s.parse::<i64>().ok(),
                _ => None,
            };
            let valid = pr_number.map(|n| n > 0).unwrap_or(false);
            if !valid {
                let raw = match pr {
                    Some(Value::String(s)) => s.clone(),
                    Some(Value::Number(n)) => n.to_string(),
                    _ => "".to_string(),
                };
                return Err(err(
                    "INVALID_PR_NUMBER",
                    &format!("Invalid --pr-number: {raw}"),
                    Some("Expected a positive integer"),
                ));
            }
            Ok(
                serde_json::json!({"cwd": cwd, "action":"checkout", "githubPrNumber": pr_number.unwrap()}),
            )
        }
        _ => Err(err(
            "INVALID_MODE",
            &format!("Invalid --mode: {mode}"),
            Some("Expected one of: branch-off, checkout-branch, checkout-pr"),
        )),
    }
}
