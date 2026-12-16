//! Order-sensitive digest of an output stream, used to prove replay determinism.

use crate::outcome::Output;

#[derive(Clone)]
pub struct Digest(blake3::Hasher);

impl Default for Digest {
    fn default() -> Self {
        Digest(blake3::Hasher::new())
    }
}

impl Digest {
    pub fn update(&mut self, o: &Output) {
        let bytes = bincode::serialize(o).expect("output serializable");
        self.0.update(&(bytes.len() as u32).to_le_bytes());
        self.0.update(&bytes);
    }
    pub fn extend<'a>(&mut self, it: impl IntoIterator<Item = &'a Output>) {
        for o in it {
            self.update(o);
        }
    }
    pub fn hex(&self) -> String {
        self.0.finalize().to_hex().to_string()
    }
}

pub fn digest_of(outputs: &[Output]) -> String {
    let mut d = Digest::default();
    d.extend(outputs);
    d.hex()
}
