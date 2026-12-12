//! Port of the pure filename->language selection logic from
//! `packages/highlight/src/parsers.ts`.
//!
//! The TS module returns Lezer/CodeMirror `Language` objects; this port
//! returns a canonical language key string seam instead (same selection
//! decisions: dockerfile basename, exact-basename map, bare-key fences,
//! extension table). Actual parsing stays TS.

pub fn get_language_key_for_file(filename: &str) -> Option<&'static str> {
    // basename after last '/' or '\\'
    let base_start = filename
        .rfind(|c| c == '/' || c == '\\')
        .map(|i| i + 1)
        .unwrap_or(0);
    let basename = &filename[base_start..];
    if basename.to_lowercase() == "dockerfile" {
        return Some("dockerfile");
    }
    let by_name: Option<&'static str> = match basename {
        "Gemfile" | "Rakefile" | "Guardfile" | "Capfile" | "Podfile" | "Vagrantfile"
        | "Brewfile" | "Thorfile" | "Fastfile" | "Appfile" | "Dangerfile" => Some("ruby"),
        "CMakeLists.txt" => Some("cmake"),
        _ => None,
    };
    if by_name.is_some() {
        return by_name;
    }
    let dot = basename.rfind('.');
    let ext_raw = match dot {
        Some(d) => &basename[d + 1..],
        None => {
            // Callers pass bare language keys; a path with no dot is not an extension lookup.
            if basename != filename {
                return None;
            }
            basename
        }
    };
    if ext_raw.is_empty() {
        return None;
    }
    let ext = ext_raw.to_lowercase();
    language_key_for_extension(&ext)
}

pub fn is_language_supported(filename: &str) -> bool {
    get_language_key_for_file(filename).is_some()
}

pub fn get_supported_extensions() -> Vec<&'static str> {
    SUPPORTED_EXTENSIONS.to_vec()
}

fn language_key_for_extension(ext: &str) -> Option<&'static str> {
    Some(match ext {
        "js" | "mjs" | "cjs" => "javascript",
        "jsx" => "jsx",
        "ts" => "typescript",
        "tsx" => "tsx",
        "c" | "h" | "cc" | "cpp" | "cxx" | "hpp" | "hxx" | "m" | "mm" => "cpp",
        "json" => "json",
        "css" => "css",
        "scss" => "css",
        "html" | "htm" => "html",
        "svelte" => "svelte",
        "astro" => "astro",
        "vue" => "vue",
        "xml" => "xml",
        "java" => "java",
        "py" => "python",
        "go" => "go",
        "php" => "php",
        "yaml" | "yml" => "yaml",
        "rs" => "rust",
        "sh" | "bash" | "zsh" => "shell",
        "dockerfile" => "dockerfile",
        "swift" => "swift",
        "dart" => "dart",
        "diff" | "patch" => "diff",
        "rb" | "rbw" | "rake" | "gemspec" | "ru" | "jbuilder" | "podspec" | "thor" => "ruby",
        "kt" | "kts" => "kotlin",
        "scala" | "sc" => "scala",
        "toml" => "toml",
        "sql" => "sql",
        "lua" => "lua",
        "proto" => "protobuf",
        "ps1" | "psd1" | "psm1" => "powershell",
        "groovy" | "gradle" => "groovy",
        "cmake" => "cmake",
        "properties" | "ini" | "conf" => "properties",
        "r" => "r",
        "pl" | "pm" => "perl",
        "tex" | "sty" | "cls" => "latex",
        "cs" => "csharp",
        "nix" => "nix",
        "tf" | "tfvars" | "hcl" => "hcl",
        "ex" | "exs" => "elixir",
        "md" => "markdown",
        "mdx" => "markdown",
        _ => return None,
    })
}

pub const SUPPORTED_EXTENSIONS: &[&str] = &[
    "js",
    "jsx",
    "ts",
    "tsx",
    "mjs",
    "cjs",
    "c",
    "h",
    "cc",
    "cpp",
    "cxx",
    "hpp",
    "hxx",
    "m",
    "mm",
    "json",
    "css",
    "scss",
    "html",
    "htm",
    "svelte",
    "astro",
    "vue",
    "xml",
    "java",
    "py",
    "go",
    "php",
    "yaml",
    "yml",
    "rs",
    "sh",
    "bash",
    "zsh",
    "dockerfile",
    "swift",
    "dart",
    "diff",
    "patch",
    "rb",
    "rbw",
    "rake",
    "gemspec",
    "ru",
    "jbuilder",
    "podspec",
    "thor",
    "kt",
    "kts",
    "scala",
    "sc",
    "toml",
    "sql",
    "lua",
    "proto",
    "ps1",
    "psm1",
    "psd1",
    "groovy",
    "gradle",
    "cmake",
    "properties",
    "ini",
    "conf",
    "r",
    "pl",
    "pm",
    "tex",
    "sty",
    "cls",
    "cs",
    "nix",
    "tf",
    "tfvars",
    "hcl",
    "ex",
    "exs",
    "md",
    "mdx",
];
