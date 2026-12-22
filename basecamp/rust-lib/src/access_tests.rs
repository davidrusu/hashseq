use super::*;

fn list(keys: &[&Identity]) -> Option<Members> {
    Some(keys.iter().map(|i| (i.key, member("someone", Role::Editor))).collect())
}

fn member(name: &str, role: Role) -> Member {
    Member { name: name.into(), role, chain: None }
}

/// A directory of its own, removed at the end.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let d = std::env::temp_dir().join(format!("nool-access-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Dir(d)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_seal_names_its_sender_and_covers_the_space_and_the_frame() {
    let (ann, bob) = (Identity::fresh().unwrap(), Identity::fresh().unwrap());
    let sealed = ann.seal("lab", b"a frame").unwrap();
    assert_eq!(sealed.len(), SEAL + 7);
    let access = Access::new(list(&[&ann]), &bob.key);
    assert_eq!(access.unseal("lab", &sealed), Some((&b"a frame"[..], Some(ann.key))));
    // Another space's, or changed anywhere: nothing.
    assert_eq!(access.unseal("lap", &sealed), None);
    for at in [1, HEAD, HEAD + 9000, SEAL - 1, SEAL, SEAL + 6] {
        let mut bad = sealed.clone();
        bad[at] ^= 1;
        assert_eq!(access.unseal("lab", &bad), None, "byte {at}");
    }
    for cut in [1, 2, HEAD, SEAL - 1, SEAL] {
        assert_eq!(access.unseal("lab", &sealed[..cut]), None, "cut at {cut}");
    }
    // Under a name not its own.
    let mut forged = bob.seal("lab", b"a frame").unwrap();
    forged[2..HEAD].copy_from_slice(&ann.key);
    assert_eq!(access.unseal("lab", &forged), None);
}

#[test]
fn a_strangers_seal_counts_as_none() {
    let (ann, eve) = (Identity::fresh().unwrap(), Identity::fresh().unwrap());
    let sealed = eve.seal("lab", b"x").unwrap();
    let access = Access::new(list(&[&ann]), &ann.key);
    assert_eq!(access.unseal("lab", &sealed), Some((&b"x"[..], None)));
    assert!(!access.takes_from(None) && !access.takes_from(Some(&eve.key)) && access.takes_from(Some(&ann.key)));
    // An open space takes anything, sealed or not.
    assert_eq!(Access::open().unseal("lab", &sealed), Some((&b"x"[..], None)));
    assert!(Access::open().takes_from(None));
    // An empty list is a list.
    assert!(!Access::new(list(&[]), &ann.key).may_edit());
}

#[test]
fn the_list_and_the_key_are_kept() {
    let dir = Dir::new("kept");
    let me = Identity::load_or_create(&dir.0).unwrap();
    assert_eq!(Identity::load_or_create(&dir.0).unwrap().key, me.key);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dir.0.join("identity.key")).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    assert_eq!(Access::load(&dir.0, "lab", &me.key).unwrap(), Access::open());
    for editors in [list(&[&me]), list(&[])] {
        let a = Access::new(editors, &me.key);
        a.save(&dir.0, "lab").unwrap();
        assert_eq!(Access::load(&dir.0, "lab", &me.key).unwrap(), a);
    }
    Access::open().save(&dir.0, "lab").unwrap();
    assert_eq!(Access::load(&dir.0, "lab", &me.key).unwrap(), Access::open());
}

/// Neither is quietly replaced: that would open the space, or lock its owner out.
#[test]
fn a_damaged_list_or_key_is_refused() {
    let dir = Dir::new("damaged");
    for text in ["", "{}", "{\"members\":[7]}", "{\"members\":[{\"key\":\"12\",\"name\":\"\",\"role\":\"editor\"}]}"] {
        std::fs::write(dir.0.join("lab.access"), text).unwrap();
        assert!(Access::load(&dir.0, "lab", &[0; 32]).is_err(), "{text}");
    }
    std::fs::write(dir.0.join("identity.key"), b"short").unwrap();
    assert!(Identity::load_or_create(&dir.0).is_err());
    assert_eq!(std::fs::read(dir.0.join("identity.key")).unwrap(), b"short");
}

#[test]
fn only_an_admin_changes_the_list_and_one_always_stays() {
    let [ann, bob, eve]: [Key; 3] = [[1; 32], [2; 32], [3; 32]];
    let open = Access::open();
    let a = open.guard(&ann, true, "ann").unwrap();
    assert_eq!(a.members().unwrap()[&ann], member("ann", Role::Admin));
    assert!(a.may_edit());
    assert_eq!(a.guard(&eve, true, "eve").unwrap(), a, "a list there is stays");

    let add = |a: &Access, by: &Key, who: Key, role| a.changed(by, Change::Put(who, member("x", role)));
    let a = add(&a, &ann, bob, Role::Editor).unwrap();
    for by in [&bob, &eve] {
        assert!(add(&a, by, eve, Role::Editor).is_err());
        assert!(a.guard(by, false, "").is_err());
    }
    assert!(open.changed(&ann, Change::Remove(bob)).is_err(), "an open space has no list");

    // The last admin neither leaves nor steps down; after another is made one, both work.
    assert!(a.changed(&ann, Change::Remove(ann)).is_err());
    assert!(add(&a, &ann, ann, Role::Editor).is_err());
    let a = add(&a, &ann, bob, Role::Admin).unwrap();
    let a = a.changed(&ann, Change::Remove(ann)).unwrap();
    assert_eq!((a.may_edit(), a.role(&bob), a.role(&ann)), (false, Some(Role::Admin), None));
    assert_eq!(a.guard(&bob, false, "").unwrap(), open);
}

#[test]
fn names_and_roles_are_kept() {
    let dir = Dir::new("names");
    let a = Access::open().guard(&[1; 32], true, "ann \"é\"").unwrap();
    let a = a.changed(&[1; 32], Change::Put([2; 32], member("", Role::Editor))).unwrap();
    a.save(&dir.0, "lab").unwrap();
    assert_eq!(Access::load(&dir.0, "lab", &[1; 32]).unwrap(), a);
}
