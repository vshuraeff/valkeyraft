//! the execution profile of every backend (docs/decisions.md section 2). glibc picks a variant of
//! each math function by the CPU, and the variants with a fused multiply-add round differently, so
//! GEO commands and scripts would store other data on another CPU. one environment variable selects
//! the same variant everywhere; this module finds a backend that runs without it.

use valkeyraft_resp::{parse_bulk, split_array};

use crate::{Result, conn::check};

/// required backend bulk and string size limit in bytes
pub const BACKEND_BULK_LEN: usize = 512 * 1024 * 1024;

/// name and version. it changes only with a decision, because a log replayed under another profile
/// gives other data
pub const PROFILE: &str = "amd64-nofma v1";
pub(crate) const VALKEY_VERSION: &str = "9.2.2";
/// the image whose math functions were examined, by the digest of its index, which holds one build for
/// each platform: run it with `--platform linux/amd64`. public for tests that start a backend
pub const PROFILE_IMAGE: &str =
    "valkey/valkey:9.2.2@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91";
/// what deploy/valkey.env sets
pub(crate) const GLIBC_TUNABLES: &str = "glibc.cpu.hwcaps=-FMA,-FMA4";

/// Lua expressions and their results in `%.17g`: for every math function that a script reaches and
/// glibc dispatches, itself or through exp, expm1 and log, one argument whose result is another one
/// with a fused multiply-add. public for test doubles of a backend
pub const PROFILE_MATH: [(&str, &str); 14] = [
    ("math.sin(56.1)", "-0.43376554097568398"),
    ("math.cos(218.5)", "0.15863755013872716"),
    ("math.tan(1.6114)", "-24.614777628148218"),
    ("math.asin(0.273)", "0.27651011551261551"),
    ("math.acos(0.956)", "0.29774656007527334"),
    ("math.atan(13.4)", "1.496307536581015"),
    ("math.atan2(0.663,3)", "0.21750393898732376"),
    ("math.exp(58.72)", "3.1752065176195106e+25"),
    ("math.log(339.48)", "5.8274150351014766"),
    ("math.log10(8.838)", "0.94635399722627445"),
    ("math.pow(60.2,0.1)", "1.5064670918359995"),
    ("math.sinh(0.378)", "0.38706622110496314"),
    ("math.cosh(1.767)", "3.0120559743984749"),
    ("math.tanh(0.0793)", "0.079134191309697122"),
];

/// a read-only script that answers the results of PROFILE_MATH
pub(crate) fn script() -> String {
    let calls = PROFILE_MATH.map(|(call, _)| call).join(",");
    format!(
        "local r={{{calls}}} for i,v in ipairs(r) do r[i]=string.format('%.17g',v) end return r"
    )
}

/// what is wrong with the backend that gave this reply to the script. an error reply, as from a
/// backend that is loading or busy, says nothing about its profile and stays an error
pub(crate) fn mismatch(reply: &[u8]) -> Result<Option<String>> {
    check(reply)?;
    let results = split_array(reply)?;
    let result = |i: usize| {
        results
            .get(i)
            .and_then(|r| parse_bulk(r))
            .unwrap_or_default()
    };
    let mut wrong = (0..PROFILE_MATH.len()).filter(|&i| result(i) != PROFILE_MATH[i].1.as_bytes());
    let Some(first) = wrong.next() else {
        return Ok(None);
    };
    let (call, want) = PROFILE_MATH[first];
    Ok(Some(format!(
        "{call} is {}, required {want} ({} of {} math results differ): run valkey-server from the \
         linux/amd64 image {PROFILE_IMAGE} with GLIBC_TUNABLES={GLIBC_TUNABLES} in its environment \
         (profile {PROFILE})",
        String::from_utf8_lossy(result(first)),
        1 + wrong.count(),
        PROFILE_MATH.len(),
    )))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::Error;

    fn reply(results: &[&str]) -> Vec<u8> {
        let items: Vec<_> = results
            .iter()
            .map(|r| format!("${}\r\n{r}\r\n", r.len()))
            .collect();
        format!("*{}\r\n{}", items.len(), items.concat()).into_bytes()
    }

    #[test]
    fn one_wrong_result_names_the_setting_and_its_value() {
        let right = PROFILE_MATH.map(|(_, want)| want);
        assert_eq!(mismatch(&reply(&right)).unwrap(), None);
        for (i, (call, want)) in PROFILE_MATH.iter().enumerate() {
            let mut results = right;
            results[i] = "0.5";
            let problem = mismatch(&reply(&results)).unwrap().unwrap();
            assert!(
                problem.starts_with(&format!("{call} is 0.5, required {want} (1 of ")),
                "{problem}"
            );
            assert!(
                problem.contains("GLIBC_TUNABLES=glibc.cpu.hwcaps=-FMA,-FMA4 in its environment"),
                "{problem}"
            );
        }
        assert!(mismatch(&reply(&right[1..])).unwrap().is_some());
    }

    #[test]
    fn a_loading_or_busy_backend_is_not_a_wrong_setting() {
        let loading = mismatch(b"-LOADING Valkey is loading the dataset in memory\r\n");
        assert!(matches!(loading, Err(Error::Loading)), "{loading:?}");
        let busy = "-BUSY Valkey is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.\r\n";
        assert!(matches!(mismatch(busy.as_bytes()), Err(Error::Backend(_))));
    }

    /// every place that starts a backend, and the docs that show it, name the image of the profile
    #[test]
    fn every_launch_place_names_the_image_of_the_profile() {
        let (name, pin) = PROFILE_IMAGE.split_once(':').unwrap();
        assert_eq!(pin.split_once('@').unwrap().0, VALKEY_VERSION);
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let mut files = [
            "README.md",
            "deploy/compose.yaml",
            "deploy/compose.n5.yaml",
            "deploy/compose.dual.yaml",
            "docs/E2E.md",
        ]
        .map(|file| root.join(file))
        .to_vec();
        let mut dirs = vec![root.join("crates")];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    dirs.push(path);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    files.push(path);
                }
            }
        }
        let mut places = 0;
        for file in files {
            let text = std::fs::read_to_string(&file).unwrap();
            let file = file.display();
            for (at, _) in text.match_indices(name) {
                let rest = &text[at + name.len()..];
                // not an image: a path or a link
                if !rest.starts_with([':', '@', '"']) {
                    continue;
                }
                let rest = rest.strip_prefix(':');
                assert!(rest.is_some_and(|r| r.starts_with(pin)), "{file}: {at}");
                assert!(text.contains("linux/amd64"), "{file}");
                places += 1;
            }
        }
        assert!(places >= 6, "{places}");
    }

    #[test]
    fn the_deployed_environment_is_that_of_the_profile() {
        let file = include_str!("../../../deploy/valkey.env");
        let set: Vec<_> = file.lines().filter(|l| !l.starts_with('#')).collect();
        assert_eq!(set, [format!("GLIBC_TUNABLES={GLIBC_TUNABLES}")]);
    }
}
