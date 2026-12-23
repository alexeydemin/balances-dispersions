fn main() {
    // sqlx::migrate!() embeds the files at build time; rebuild when one is added.
    println!("cargo:rerun-if-changed=migrations");
}
