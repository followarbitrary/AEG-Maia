use super::*;
use crate::memory::SharedMemory;
use std::sync::Arc;

fn attach(spec: ZoneSpec) -> Region {
    let bytes = SharedMemory::minimum_zone_bytes(std::slice::from_ref(&spec)).unwrap();
    let store =
        Arc::new(SharedMemory::create_with_zones(bytes, std::slice::from_ref(&spec)).unwrap());
    store.region(&spec.name).unwrap()
}

#[test]
fn fixed_objects_wrap_and_check_bounds() {
    let c = Counter::attach(attach(Counter::zone("zone"))).unwrap();
    assert_eq!(c.sub(1), 0);
    assert_eq!(c.load(), u64::MAX);
    assert_eq!(c.add(2), u64::MAX);
    assert_eq!(c.load(), 1);
    assert!(Bitmap::zone("bits", 0).is_err());
    let b = Bitmap::attach(attach(Bitmap::zone("bits", 65).unwrap())).unwrap();
    for i in [0, 63, 64] {
        assert!(!b.test(i).unwrap());
        assert!(!b.test_and_set(i).unwrap());
        assert!(b.test_and_set(i).unwrap());
        b.clear(i).unwrap();
        assert!(!b.test(i).unwrap());
        b.set(i).unwrap();
    }
    for i in [65, usize::MAX] {
        assert_eq!(b.test(i), Err(Error::Invalid));
        assert_eq!(b.test_and_set(i), Err(Error::Invalid));
        assert_eq!(b.clear(i), Err(Error::Invalid));
    }
}

#[test]
fn tree_public_contract() {
    let t = RBTree::attach(attach(RBTree::zone("tree", 16384))).unwrap();
    assert_eq!(t.insert(7, 5), Ok(None));
    assert_eq!(t.insert(7, 8), Ok(Some(5)));
    assert_eq!(t.get(7), Ok(Some(8)));
    assert_eq!(t.lower_bound(6), Ok(Some((7, 8))));
    assert_eq!(t.remove(7), Ok(Some(8)));
    assert_eq!(t.lower_bound(0), Ok(None));
    t.validate().unwrap();
}

#[test]
fn dict_collision_chains_replacement_and_exhaustion() {
    assert_eq!(Dict::zone("bad", 8192, 0, 0), Err(Error::Invalid));
    let d = Dict::attach(attach(Dict::zone("dict", 8192, 1, 1).unwrap())).unwrap();
    assert_eq!(d.get(b"absent"), Ok(None));
    assert!(d.insert_if_absent(b"x", b"one").unwrap());
    assert!(!d.insert_if_absent(b"x", b"two").unwrap());
    assert_eq!(d.set(b"", b""), Ok(None));
    d.set(b"other", b"2").unwrap();
    assert_eq!(d.set(b"x", b"new"), Ok(Some(b"one".to_vec())));
    assert_eq!(d.set(b"x", &[8; 9000]), Err(Error::Full));
    assert_eq!(d.get(b"x").unwrap().unwrap(), b"new");
    assert_eq!(d.remove(b"other").unwrap().unwrap(), b"2");
    assert_eq!(d.remove(b"other"), Ok(None));
    assert_eq!(d.remove(b"").unwrap().unwrap(), b"");
    assert_eq!(d.set(b"x", b"longer").unwrap().unwrap(), b"new");
    for i in 1u64.. {
        if d.set(&i.to_le_bytes(), b"value") == Err(Error::Full) {
            break;
        }
        assert!(i < 150);
    }
    assert_eq!(d.get(b"x").unwrap().unwrap(), b"longer");
    d.validate().unwrap();
}

#[test]
fn container_and_business_compatibility_are_independent() {
    let zone = Dict::zone("book::ids", 8192, 1, 8).unwrap().key_schema(5);
    let memory =
        Arc::new(SharedMemory::create_with_zones(16384, std::slice::from_ref(&zone)).unwrap());
    let r = memory.region("book::ids").unwrap();
    assert_eq!(r.header().unwrap().key_schema, 5);
    let d = Dict::attach(r).unwrap();
    d.set(b"existing", b"ok").unwrap();
    assert!(memory.check_zones(&[zone.key_schema(6)]).is_err());
    assert_eq!(d.get(b"existing").unwrap().unwrap(), b"ok");
}
