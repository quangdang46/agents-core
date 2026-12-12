//! Port of `packages/configuration/src/listen.ts`.

use agents_kernel_js::js_text::js_trim;

/// `getMainListenAddress`: pipe/unix/POSIX-path listeners use the whole
/// trimmed string; anything else (including a Windows drive path, which is
/// not a valid listen target) keeps the first comma segment of the
/// *original* string, trimmed.
pub fn get_main_listen_address(listen: &str) -> String {
    let trimmed = js_trim(listen);
    if trimmed.starts_with("\\\\.\\pipe\\")
        || trimmed.starts_with("pipe://")
        || trimmed.starts_with("unix://")
        || trimmed.starts_with('/')
        || trimmed.starts_with('~')
    {
        return trimmed.to_string();
    }
    first_segment(listen)
}

fn first_segment(listen: &str) -> String {
    let first = listen.split(',').next().unwrap_or(listen);
    js_trim(first).to_string()
}
