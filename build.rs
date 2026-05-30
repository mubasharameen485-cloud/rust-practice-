fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Ye line Translator ko batati hai ke proto file kahan pari hai
    tonic_build::compile_protos("proto/system_status.proto")?;
    Ok(())
}