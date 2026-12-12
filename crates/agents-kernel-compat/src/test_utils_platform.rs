//! Port of `packages/server/src/test-utils/platform.ts`.

pub fn is_platform(current: &str, platforms: &[String]) -> bool {
    platforms.iter().any(|p| p == current)
}
