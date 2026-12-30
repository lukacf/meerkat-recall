//! Reverse-index targets for Recall's finalize closure. No database or key custody.
//!
//! A row's targets are opaque keyed HMAC-SHA256 values over everything the
//! storage closure can match a removed item against: the exact identity tokens
//! of [`super::recall_reference_tokens`], every UUID the closure's id
//! collector can derive, and every record key its key collector can derive.
//! The target set is a superset by construction: the closure still decides
//! every candidate with its exact predicate, so an extra target only costs a
//! lookup, while a missing one would hide a dependent row.
//!
//! Keying discipline is the erasure fence's: the same 32-byte journal key and
//! the same journal-identity and space prefix, under a separate domain, so a
//! target never equals an identity token and nothing stored is plaintext.
use super::{field, invalid, json_reference_id, recall_reference_tokens, MAX_DECODED_BYTES};
use super::MAX_DEPTH;
use crate::err::Error;
use crate::sql::{Id, Number, Thing, Value};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::collections::BTreeSet;

/// Separate from the identity-token domain, sharing its key and store prefix.
const TARGET_DOMAIN: &[u8] = b"meerkat-recall/reference-target/v1\0";
const TARGET_UUID: u8 = 1;
const TARGET_KEY: u8 = 2;
/// Arrays of at least this many floats are search vectors, emptied by the
/// storage inventory before its collectors run.
const SEARCH_VECTOR_MIN_LEN: usize = 8;
// The optional broad index can stop early and mark the row incomplete.
// Keep its original work bound independent of exact membership capacity.
const MAX_NODES: usize = 1_000_000;

/// Store-bound target hasher. Clone the prefixed state per target.
pub(super) struct TargetMac(Hmac<Sha256>);

impl TargetMac {
	pub(super) fn new(journal_identity: &str, space: &str, key: &[u8; 32]) -> Result<Self, Error> {
		let journal = uuid::Uuid::parse_str(journal_identity)
			.map_err(|_| invalid("invalid journal identity"))?;
		if journal.to_string() != journal_identity || space.is_empty() {
			return Err(invalid("invalid journal identity or space"));
		}
		let mut mac =
			Hmac::<Sha256>::new_from_slice(key).map_err(|_| invalid("invalid reference key"))?;
		let mut prefix = TARGET_DOMAIN.to_vec();
		field(&mut prefix, journal_identity.as_bytes());
		field(&mut prefix, space.as_bytes());
		mac.update(&prefix);
		Ok(Self(mac))
	}

	fn target(&self, kind: u8, bytes: &[u8]) -> String {
		let mut message = vec![kind];
		field(&mut message, bytes);
		let mut mac = self.0.clone();
		mac.update(&message);
		hex::encode(mac.finalize().into_bytes())
	}

	pub(super) fn uuid(&self, id: &uuid::Uuid) -> String {
		self.target(TARGET_UUID, id.as_bytes())
	}

	pub(super) fn key(&self, key: &str) -> String {
		self.target(TARGET_KEY, key.as_bytes())
	}
}

/// A row's complete or explicitly incomplete target set.
pub struct ReferenceTargets {
	pub targets: Vec<String>,
	/// False when a node, depth or decoded-byte bound stopped the walk. The
	/// closure must then treat the row as a candidate for every removal.
	pub complete: bool,
}

struct Walker<'a> {
	mac: &'a TargetMac,
	targets: BTreeSet<String>,
	remaining_nodes: usize,
	decoded_bytes: usize,
	complete: bool,
}

/// The storage closure's string gate: `table:` with a plain identifier, or
/// an escaped table.
fn may_be_record_reference(value: &str) -> bool {
	let Some((table, _)) = value.split_once(':') else {
		return false;
	};
	value.starts_with(['`', '⟨'])
		|| (!table.is_empty()
			&& table.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_'))
}

fn uuid_window(bytes: &[u8]) -> Option<uuid::Uuid> {
	std::str::from_utf8(bytes).ok().and_then(|text| uuid::Uuid::parse_str(text).ok())
}

impl Walker<'_> {
	/// False once a bound is reached; the row is then marked incomplete.
	fn consume(&mut self, depth: usize) -> bool {
		if depth > MAX_DEPTH || self.remaining_nodes == 0 {
			self.complete = false;
			return false;
		}
		self.remaining_nodes -= 1;
		true
	}

	/// Every hyphenated UUID anywhere, and every 32-digit hex run bounded by
	/// non-hex characters. Each spelling the closure parses (whole string,
	/// `u'..'`, `table:..`, displayed things, braced and URN forms) contains
	/// one of these.
	fn uuids(&mut self, value: &str) {
		let bytes = value.as_bytes();
		if bytes.len() >= 36 {
			for start in 0..=bytes.len() - 36 {
				let window = &bytes[start..start + 36];
				let shaped = window.iter().enumerate().all(|(index, byte)| {
					if matches!(index, 8 | 13 | 18 | 23) {
						*byte == b'-'
					} else {
						byte.is_ascii_hexdigit()
					}
				});
				if shaped {
					if let Some(id) = uuid_window(window) {
						self.targets.insert(self.mac.uuid(&id));
					}
				}
			}
		}
		let mut start = 0;
		while start < bytes.len() {
			if !bytes[start].is_ascii_hexdigit() {
				start += 1;
				continue;
			}
			let mut end = start;
			while end < bytes.len() && bytes[end].is_ascii_hexdigit() {
				end += 1;
			}
			if end - start == 32 {
				if let Some(id) = uuid_window(&bytes[start..end]) {
					self.targets.insert(self.mac.uuid(&id));
				}
			}
			start = end;
		}
	}

	/// Every key spelling `normalized_native_key` can produce for `id`.
	fn thing_keys(&mut self, id: &Thing) {
		self.targets.insert(self.mac.key(&id.to_string()));
		let uuid = match &id.id {
			Id::String(value) => uuid::Uuid::parse_str(value).ok(),
			Id::Uuid(value) => Some(uuid::Uuid::from_bytes(*value.as_bytes())),
			_ => None,
		};
		if let Some(uuid) = uuid {
			self.targets.insert(self.mac.key(&format!("{}:{uuid}", id.tb)));
		}
	}

	fn string(&mut self, value: &str, depth: usize) {
		if !self.consume(depth) {
			return;
		}
		self.uuids(value);
		if may_be_record_reference(value) {
			self.targets.insert(self.mac.key(value));
			if let Ok(id) = crate::syn::thing(value) {
				self.thing_keys(&id);
				// Composite identities may contain core references.
				match &id.id {
					Id::Array(values) => {
						self.json(&projection(&Value::Array(values.clone())), depth + 1);
					}
					Id::Object(values) => {
						self.json(&projection(&Value::Object(values.clone())), depth + 1);
					}
					_ => {}
				}
			}
		}
		if matches!(value.trim_start().as_bytes().first(), Some(b'{' | b'[' | b'"')) {
			match self.decoded_bytes.checked_add(value.len()) {
				Some(total) if total <= MAX_DECODED_BYTES => self.decoded_bytes = total,
				_ => {
					self.complete = false;
					return;
				}
			}
			match serde_json::from_str::<serde_json::Value>(value) {
				Ok(decoded) => self.json(&decoded, depth + 1),
				Err(error) if error.to_string().starts_with("recursion limit exceeded") => {
					self.complete = false;
				}
				Err(_) => {}
			}
		}
	}

	/// Candidate identities of an object declaring `tb`/`table` and `id`,
	/// covering the embedded extension identity rules.
	fn declared_object(&mut self, table: &str, id: &serde_json::Value) {
		let mut candidates = Vec::new();
		match id {
			serde_json::Value::String(text) => {
				if let Some((_, key)) = text.split_once(':') {
					if let Ok(parsed) = crate::syn::thing(text) {
						candidates.push(parsed);
					}
					candidates.push(Thing::from((table, key)));
				}
				candidates.push(Thing::from((table, text.as_str())));
			}
			serde_json::Value::Object(nested) => match nested.get("id") {
				Some(serde_json::Value::String(key)) => {
					candidates.push(Thing::from((table, key.as_str())));
				}
				Some(serde_json::Value::Number(key)) => {
					if let Some(key) = key.as_i64() {
						candidates.push(Thing::from((table, Id::Number(key))));
					}
				}
				_ => {}
			},
			_ => {}
		}
		if let Some(id) = json_reference_id(id) {
			candidates.push(Thing::from((table, id)));
		}
		for candidate in &candidates {
			self.thing_keys(candidate);
		}
	}

	fn json(&mut self, value: &serde_json::Value, depth: usize) {
		if !self.consume(depth) {
			return;
		}
		match value {
			serde_json::Value::String(value) => self.string(value, depth + 1),
			serde_json::Value::Array(values) => {
				for value in values {
					self.json(value, depth + 1);
				}
			}
			serde_json::Value::Object(values) => {
				if let (Some(table), Some(id)) = (
					values
						.get("tb")
						.or_else(|| values.get("table"))
						.and_then(serde_json::Value::as_str),
					values.get("id"),
				) {
					self.declared_object(table, id);
				}
				for (key, value) in values {
					self.string(key, depth + 1);
					self.json(value, depth + 1);
				}
			}
			_ => {}
		}
	}
}

/// The storage inventory's JSON projection of a native row, with search
/// vectors emptied: integers stay numbers, strands stay strings and every
/// other scalar becomes its native display.
pub(super) fn projection(value: &Value) -> serde_json::Value {
	match value {
		Value::None | Value::Null => serde_json::Value::Null,
		Value::Bool(value) => serde_json::Value::Bool(*value),
		Value::Number(Number::Int(value)) => serde_json::Value::Number((*value).into()),
		Value::Strand(value) => serde_json::Value::String(value.0.clone()),
		Value::Array(values) => {
			if values.len() >= SEARCH_VECTOR_MIN_LEN
				&& values.iter().all(|item| matches!(item, Value::Number(Number::Float(_))))
			{
				return serde_json::Value::Array(Vec::new());
			}
			serde_json::Value::Array(values.iter().map(projection).collect())
		}
		Value::Object(values) => serde_json::Value::Object(
			values.iter().map(|(key, value)| (key.clone(), projection(value))).collect(),
		),
		value => serde_json::Value::String(value.to_string()),
	}
}

/// Identity tokens plus UUID and record-key targets of one fully evaluated row.
pub fn recall_reference_targets(
	journal_identity: &str,
	space: &str,
	key: &[u8; 32],
	typed_uuid_tables: &[String],
	value: &Value,
) -> Result<ReferenceTargets, Error> {
	let mac = TargetMac::new(journal_identity, space, key)?;
	let mut walker = Walker {
		mac: &mac,
		targets: BTreeSet::new(),
		remaining_nodes: MAX_NODES,
		decoded_bytes: 0,
		complete: true,
	};
	walker.json(&projection(value), 0);
	let mut complete = walker.complete;
	let mut targets = walker.targets;
	// The identity tokens' own bounds refuse oversized rows; such a row is
	// still indexed, as incomplete, so the closure always reads it.
	match recall_reference_tokens(journal_identity, space, key, typed_uuid_tables, value) {
		Ok(tokens) => targets.extend(tokens),
		Err(_) => complete = false,
	}
	Ok(ReferenceTargets {
		targets: targets.into_iter().collect(),
		complete,
	})
}

/// The target a removed UUID matches.
pub fn recall_reference_uuid_target(
	journal_identity: &str,
	space: &str,
	key: &[u8; 32],
	id: &uuid::Uuid,
) -> Result<String, Error> {
	Ok(TargetMac::new(journal_identity, space, key)?.uuid(id))
}

/// The target a removed record key (`table:key` spelling) matches.
pub fn recall_reference_key_target(
	journal_identity: &str,
	space: &str,
	key: &[u8; 32],
	record_key: &str,
) -> Result<String, Error> {
	Ok(TargetMac::new(journal_identity, space, key)?.key(record_key))
}

/// SQL: `recall::reference_targets(journal, space, key, typed_tables, value)`
/// returns `{ targets: array<string>, complete: bool }`.
pub fn reference_targets(arguments: Vec<Value>) -> Result<Value, Error> {
	let [Value::Strand(journal), Value::Strand(space), Value::Bytes(key), Value::Array(tables), value]: [Value; 5] = arguments.try_into()
		.map_err(|_| invalid("expected journal, space, private bytes, typed tables and value"))?
	else {
		return Err(invalid("invalid reference target argument types"));
	};
	let key: &[u8; 32] =
		key.as_slice().try_into().map_err(|_| invalid("invalid reference key length"))?;
	let tables = tables
		.0
		.into_iter()
		.map(|table| match table {
			Value::Strand(table) => Ok(table.0),
			_ => Err(invalid("invalid typed table configuration")),
		})
		.collect::<Result<Vec<_>, _>>()?;
	let result = recall_reference_targets(journal.as_str(), space.as_str(), key, &tables, &value)?;
	let mut object = std::collections::BTreeMap::new();
	object.insert(
		"targets".to_owned(),
		Value::Array(result.targets.into_iter().map(Value::from).collect::<Vec<_>>().into()),
	);
	object.insert("complete".to_owned(), Value::Bool(result.complete));
	Ok(Value::Object(object.into()))
}
