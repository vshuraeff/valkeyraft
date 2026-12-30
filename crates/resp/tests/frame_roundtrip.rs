use proptest::prelude::*;
use valkeyraft_resp::{FrameScan, Scan, frame_len, split_array};

#[derive(Debug, Clone)]
enum F {
    Simple(String),
    Err(String),
    Int(i64),
    Bulk(Vec<u8>),
    NullBulk,
    NullArray,
    Null3,
    Bool(bool),
    Double(String),
    Big(String),
    Verbatim(Vec<u8>),
    BlobErr(Vec<u8>),
    Array(Vec<F>),
    Set(Vec<F>),
    Push(Vec<F>),
    Map(Vec<(F, F)>),
    Attr(Vec<(F, F)>, Box<F>),
}

fn blob(out: &mut Vec<u8>, t: u8, data: &[u8]) {
    out.push(t);
    out.extend_from_slice(data.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
}

fn agg(out: &mut Vec<u8>, t: u8, n: usize) {
    out.push(t);
    out.extend_from_slice(n.to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
}

fn pairs(v: &[(F, F)], out: &mut Vec<u8>) {
    for (k, e) in v {
        enc(k, out);
        enc(e, out);
    }
}

fn enc(f: &F, out: &mut Vec<u8>) {
    match f {
        F::Simple(s) => out.extend_from_slice(format!("+{s}\r\n").as_bytes()),
        F::Err(s) => out.extend_from_slice(format!("-{s}\r\n").as_bytes()),
        F::Int(n) => out.extend_from_slice(format!(":{n}\r\n").as_bytes()),
        F::Bulk(d) => blob(out, b'$', d),
        F::NullBulk => out.extend_from_slice(b"$-1\r\n"),
        F::NullArray => out.extend_from_slice(b"*-1\r\n"),
        F::Null3 => out.extend_from_slice(b"_\r\n"),
        F::Bool(b) => out.extend_from_slice(if *b { b"#t\r\n" } else { b"#f\r\n" }),
        F::Double(s) => out.extend_from_slice(format!(",{s}\r\n").as_bytes()),
        F::Big(s) => out.extend_from_slice(format!("({s}\r\n").as_bytes()),
        F::Verbatim(d) => {
            let mut v = b"txt:".to_vec();
            v.extend_from_slice(d);
            blob(out, b'=', &v);
        }
        F::BlobErr(d) => blob(out, b'!', d),
        F::Array(v) | F::Set(v) | F::Push(v) => {
            let t = match f {
                F::Array(_) => b'*',
                F::Set(_) => b'~',
                _ => b'>',
            };
            agg(out, t, v.len());
            v.iter().for_each(|e| enc(e, out));
        }
        F::Map(v) => {
            agg(out, b'%', v.len());
            pairs(v, out);
        }
        F::Attr(v, inner) => {
            agg(out, b'|', v.len());
            pairs(v, out);
            enc(inner, out);
        }
    }
}

fn frame() -> impl Strategy<Value = F> {
    let leaf = prop_oneof![
        "[a-zA-Z0-9 ]{0,12}".prop_map(F::Simple),
        "[A-Z]{3,6} [a-z ]{0,10}".prop_map(F::Err),
        any::<i64>().prop_map(F::Int),
        prop::collection::vec(any::<u8>(), 0..40).prop_map(F::Bulk),
        Just(F::NullBulk),
        Just(F::NullArray),
        Just(F::Null3),
        any::<bool>().prop_map(F::Bool),
        "-?[0-9]{1,5}\\.[0-9]{1,3}".prop_map(F::Double),
        "-?[0-9]{1,30}".prop_map(F::Big),
        prop::collection::vec(any::<u8>(), 0..20).prop_map(F::Verbatim),
        prop::collection::vec(any::<u8>(), 0..20).prop_map(F::BlobErr),
    ];
    leaf.prop_recursive(4, 48, 5, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..5).prop_map(F::Array),
            prop::collection::vec(inner.clone(), 0..4).prop_map(F::Set),
            prop::collection::vec(inner.clone(), 0..4).prop_map(F::Push),
            prop::collection::vec((inner.clone(), inner.clone()), 0..3).prop_map(F::Map),
            (
                prop::collection::vec((inner.clone(), inner.clone()), 0..2),
                inner
            )
                .prop_map(|(a, v)| F::Attr(a, Box::new(v))),
        ]
    })
}

proptest! {
    #[test]
    fn frame_len_matches_encoding(f in frame()) {
        let mut wire = Vec::new();
        enc(&f, &mut wire);
        prop_assert_eq!(frame_len(&wire).unwrap(), Some(wire.len()));
        let mut scan = FrameScan::default();
        for cut in 0..wire.len() {
            prop_assert_eq!(frame_len(&wire[..cut]).unwrap(), None, "prefix {}", cut);
            let Scan::Cut(least) = scan.scan(&wire[..cut]).unwrap() else {
                return Err(TestCaseError::fail("a complete prefix"));
            };
            prop_assert!(cut < least && least <= wire.len(), "{} of {}", least, wire.len());
        }
        prop_assert_eq!(scan.scan(&wire).unwrap(), Scan::Complete(wire.len()));
        let mut more = wire.clone();
        more.extend_from_slice(b"+tail\r\n");
        prop_assert_eq!(frame_len(&more).unwrap(), Some(wire.len()));
    }

    #[test]
    fn split_array_cuts_elements(items in prop::collection::vec(frame(), 0..6)) {
        let mut wire = Vec::new();
        enc(&F::Array(items.clone()), &mut wire);
        let parts = split_array(&wire).unwrap();
        prop_assert_eq!(parts.len(), items.len());
        for (part, item) in parts.iter().zip(&items) {
            let mut one = Vec::new();
            enc(item, &mut one);
            prop_assert_eq!(*part, &one[..]);
        }
    }
}
