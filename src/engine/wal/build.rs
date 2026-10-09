fn main() {
    println!("cargo:rerun-if-changed=src/engine/wal/entry.proto");
    protobuf_codegen_pure::Codegen::new()
        .out_dir(std::env::var("OUT_DIR").expect("Cargo sets OUT_DIR"))
        .inputs(["src/engine/wal/entry.proto"])
        .include("src/engine/wal")
        .customize(protobuf_codegen_pure::Customize {
            gen_mod_rs: Some(true),
            ..Default::default()
        })
        .run()
        .expect("compile WAL protobuf schema");
}
