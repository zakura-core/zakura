use super::section_roots::{compact_blocks, trusted_tree, LocatedNote};
use super::*;
use std::io::{BufRead, BufReader};
use zakura_pir_client::recovery_witness::{transport, Error, Pool};

use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Bytes, Request, StatusCode};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};

struct Http(Client<HttpConnector, Full<Bytes>>);

impl Http {
    async fn read(&self, request: Request<Full<Bytes>>, limit: usize) -> Result<Vec<u8>, Error> {
        tokio::time::timeout(Duration::from_secs(30), async {
            let response = self
                .0
                .request(request)
                .await
                .map_err(|_| Error::Transport("loopback request failed".into()))?;
            match response.status() {
                StatusCode::OK => (),
                StatusCode::GONE => return Err(Error::Revision),
                status => return Err(Error::Transport(status.to_string())),
            }
            let bytes = Limited::new(response.into_body(), limit)
                .collect()
                .await
                .map_err(|_| Error::Malformed)?;
            Ok(bytes.to_bytes().to_vec())
        })
        .await
        .map_err(|_| Error::Transport("loopback request timed out".into()))?
    }
}

impl transport::Transport for Http {
    async fn get(&self, url: &str, limit: usize) -> Result<Vec<u8>, Error> {
        let request = Request::get(url)
            .body(Full::default())
            .map_err(|_| Error::Malformed)?;
        self.read(request, limit).await
    }
    async fn post(&self, url: &str, body: Vec<u8>, limit: usize) -> Result<Vec<u8>, Error> {
        let request = Request::post(url)
            .body(Full::new(body.into()))
            .map_err(|_| Error::Malformed)?;
        self.read(request, limit).await
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires local recovery services and the wallet scanner"]
async fn live_services_agree() {
    let net = network(Some(Height(259)));
    let wallet = Wallet {
        key: SpendingKey::from_zip32_seed(&[7; 32], 1, 0u32.try_into().unwrap()).unwrap(),
    };
    let dir = tempfile::tempdir().unwrap();
    let config = node_config(&net, dir.path(), &wallet.address());
    let node = RunningNode::start(&config, dir.path()).await;
    for count in [50, 50, 50, 50, 50, 8] {
        node.call("generate", json!([count])).await;
    }
    let tip = Height(258);
    let trusted = trusted_tree(&node, tip).await;
    let mut services = Command::new("python3")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/recovery_proof/services.py"))
        .arg(format!("http://{}", config.rpc.listen_addr.unwrap()))
        .arg(hex::encode(node.block(0).await.hash().0))
        .arg(tip.0.to_string())
        .arg(hex::encode(trusted.block_hash))
        .arg(trusted.notes.to_string())
        .arg(hex::encode(trusted.root))
        .current_dir(dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut origin = String::new();
    BufReader::new(services.stdout.take().unwrap())
        .read_line(&mut origin)
        .unwrap();
    let origin = origin.trim();
    assert!(
        origin.starts_with("http://127.0.0.1:"),
        "local services did not start"
    );
    let indexed: Vec<Value> =
        serde_json::from_slice(&std::fs::read(dir.path().join("compact.json")).unwrap()).unwrap();
    let blocks = compact_blocks(&node).await;
    assert_eq!(indexed.len(), blocks.len());
    for (found, block) in indexed.iter().zip(&blocks) {
        let actions: Vec<_> = block
            .ironwood
            .iter()
            .map(|a| {
                [
                    hex::encode(a.nullifier),
                    hex::encode(a.output.commitment),
                    hex::encode(a.output.ephemeral_key),
                    hex::encode(a.output.ciphertext),
                ]
            })
            .collect();
        assert_eq!(
            *found,
            json!([block.height, hex::encode(block.hash), actions]),
            "compact mismatch at {}",
            block.height
        );
    }
    let http = Http(Client::builder(TokioExecutor::new()).build_http());
    let published = transport::head(origin, &http, "Regtest", Pool::Ironwood)
        .await
        .unwrap();
    let head = published.check(&trusted).unwrap();
    let client = transport::open(origin, &http, &head, "Regtest")
        .await
        .unwrap()
        .unwrap();
    let notes = wallet.notes(&node).await;
    let old = LocatedNote::find(&notes, &blocks, Height(100));
    let group = head.layout().group_of(old.position);
    let rows = transport::fetch(origin, &http, &client, [group])
        .await
        .unwrap();
    let lower = rows[&group].siblings(old.position, &old.leaf).unwrap();
    let path = head.path(old.position, &old.leaf, Some(&lower)).unwrap();
    assert_eq!(path.root(&old.leaf).unwrap(), trusted.root);
    let restored: Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("wallet.json")).unwrap()).unwrap();
    let index = restored["positions"]
        .as_array()
        .unwrap()
        .iter()
        .position(|pos| *pos == json!(old.position))
        .expect("wallet found the note");
    let siblings: Vec<Option<[u8; 32]>> =
        serde_json::from_value(restored["siblings"][index].clone()).unwrap();
    assert_eq!(path.siblings(), siblings.as_slice());
    old.input(&node, tip, &path).await;
    drop(services.stdin.take());
    assert!(services.wait().unwrap().success());
    node.stop();
}
