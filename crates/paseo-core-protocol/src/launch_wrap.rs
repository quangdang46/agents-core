//! Port of `packages/server/src/utils/launch-wrap.ts`.

/// `applyLaunchWrap`: no wrap returns the launch unchanged; otherwise the
/// wrap executable becomes the command with `[...wrapArgs, command, ...args]`.
pub fn apply_launch_wrap(
    command: &str,
    args: &[String],
    wrap: Option<&[String]>,
) -> (String, Vec<String>) {
    match wrap {
        None => (command.to_string(), args.to_vec()),
        Some(wrap) if wrap.is_empty() => (command.to_string(), args.to_vec()),
        Some(wrap) => {
            let mut next_args: Vec<String> = wrap[1..].to_vec();
            next_args.push(command.to_string());
            next_args.extend(args.iter().cloned());
            (wrap[0].clone(), next_args)
        }
    }
}
