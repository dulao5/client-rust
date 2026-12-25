// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

/// Fields that are rarely set, or read once, but large (an `errorpb::Error` is 576 bytes, a
/// `KeyError` 744). Inline, they made every response about 2 KB, moved several times per request.
const BOXED_FIELDS: &[&str] = &[
    "region_error",
    "exec_details_v2",
    "GetResponse.error",
    "BatchGetResponse.error",
    "ScanResponse.error",
    "KvPair.error",
    ".coprocessor.Response.locked",
];

fn main() {
    let mut config = prost_build::Config::new();
    for field in BOXED_FIELDS {
        config.boxed(field);
    }
    tonic_build::configure()
        .emit_rerun_if_changed(false)
        .build_server(false)
        .include_file("mod.rs")
        .out_dir("src/generated")
        .compile_with_config(
            config,
            &glob::glob("proto/*.proto")
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            &["proto/include", "proto"],
        )
        .unwrap();
}
