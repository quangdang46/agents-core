//! Pure decision core for `packages/server/src/server/session-admission-auth.ts`.
//! TS performs async credential verification (localCredential/bcrypt/verifyPassword).

use serde_json::{json, Value};

/// `password_verification`: None = no verifier callback (TS will bcrypt-compare),
/// Some({ok,throttled}) = verifier result.
pub fn decide_session_admission(
    credential_kind: Option<&str>,
    password_hash_present: bool,
    local_credential_matches: bool,
    password_verification: Option<&Value>,
) -> Value {
    // Check localCredential before early !passwordHash return.
    if credential_kind == Some("localCredential") {
        if local_credential_matches {
            return json!({"kind":"admission","authMethod":"local_credential"});
        }
        if password_hash_present {
            return json!({"kind":"rejection","reason":"incorrect_password"});
        }
    }
    if !password_hash_present {
        return json!({"kind":"admission","authMethod":"unprotected"});
    }
    match credential_kind {
        None => json!({"kind":"rejection","reason":"password_required"}),
        Some("password") => {
            if let Some(v) = password_verification {
                let throttled = v.get("throttled").and_then(Value::as_bool).unwrap_or(false);
                if throttled {
                    return json!({"kind":"rejection","reason":"throttled"});
                }
                let ok = v.get("ok").and_then(Value::as_bool).unwrap_or(false);
                if ok {
                    json!({"kind":"admission","authMethod":"password"})
                } else {
                    json!({"kind":"rejection","reason":"incorrect_password"})
                }
            } else {
                json!({"kind":"compare_password"})
            }
        }
        Some(_) => json!({"kind":"rejection","reason":"incorrect_password"}),
    }
}
