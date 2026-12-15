//! Offline release tool. Signing keys never go to an adxlet or a checkpoint backend.
use adx_checkpoint_storage::execd::{Policy, Store, MAX_ELF};
use ring::signature::Ed25519KeyPair;
use sha2::{Digest, Sha256};
use std::{env, fs, io::Write, path::Path};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let usage = "sign POLICY DIGEST ELF HEADER KEY_ID PKCS8_DER | preview|backfill POLICY DIGEST ELF HEADER SHARED_PREFIX_OR_S3_CONFIG";
    let [op, config, digest, binary, header, rest @ ..] = args.as_slice() else {
        return Err(usage.into());
    };
    let policy = Policy::parse(&fs::read(config)?)?;
    let key = policy.path(digest)?;
    let elf = fs::read(binary)?;
    adx_core::checkpoint::verify_elf(&elf, std::env::consts::ARCH)?;
    if elf.len() > MAX_ELF || format!("{:x}", Sha256::digest(&elf)) != *digest {
        return Err("release ELF does not match platform or expected digest".into());
    }
    match (op.as_str(), rest) {
        ("sign", [id, private]) => {
            let pair = Ed25519KeyPair::from_pkcs8_maybe_unchecked(&fs::read(private)?)
                .map_err(|_| "invalid Ed25519 PKCS#8")?;
            let bytes = policy.sign_header(digest, elf.len(), id, &pair)?;
            let mut file = fs::File::create_new(header)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            println!("signed {key} by {id}");
        }
        ("preview" | "backfill", [root]) => {
            let prefix = Path::new(root).canonicalize()?;
            let store = if prefix.is_file() {
                let config: adx_checkpoint_storage::StorageConfig =
                    serde_json::from_slice(&fs::read(prefix)?)?;
                if config.shared_scope().is_none() {
                    return Err("S3 backfill requires a pinned endpoint".into());
                }
                config.build()?.execd_store()?
            } else if prefix.join("store-id").is_file() {
                Store::Filesystem(prefix)
            } else {
                return Err("not a checkpoint prefix".into());
            };
            let mut data = fs::read(header)?;
            policy.verify_header(&data, digest, elf.len())?;
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(async {
                    if store.present(&policy, digest, elf.len()).await? {
                        store.read(&policy, digest).await?;
                        println!("verified {key}");
                    } else if op == "backfill" {
                        data.extend(elf);
                        store.create(&policy, digest, data).await?;
                        println!("published {key}");
                    } else {
                        println!("missing {key}");
                    }
                    Ok::<_, adx_core::Error>(())
                })?;
        }
        _ => return Err(usage.into()),
    }
    Ok(())
}
