use super::*;
use crate::kb_edit;
use crate::space;

const ANN: Actor = Actor { author: "ann", at_ms: 1 };
const BOB: Actor = Actor { author: "bob", at_ms: 2 };
const MAX: usize = 150_000;

fn page_of(sp: &mut SpaceState, title: &str, texts: &[&str]) -> (Id, Vec<Id>) {
    let page = kb_edit::create_page(sp, None).unwrap();
    kb_edit::set_title(sp, &page, title, None).unwrap();
    let mut at = core_id(&kb::page_blocks(&sp.web, &page).unwrap().leaves[0].block.obj);
    let mut blocks = vec![at];
    for (i, text) in texts.iter().enumerate() {
        if i > 0 {
            at = kb_edit::insert_block(sp, &page, Some(at), "").unwrap().block;
            blocks.push(at);
        }
        kb_edit::edit(sp, &at, 0, 0, text).unwrap();
    }
    (page, blocks)
}

fn told(changes: &[t::KbChange]) -> Vec<String> {
    use t::KbChangePart_Op as P;
    changes
        .iter()
        .map(|c| {
            let parts: String = c
                .parts
                .iter()
                .map(|p| match p.op {
                    P::Same => p.text.clone(),
                    P::Added => format!("+{}+", p.text),
                    P::Removed => format!("-{}-", p.text),
                })
                .collect();
            format!("{:?} {}:{parts}", c.change, c.gap)
        })
        .collect()
}

#[test]
fn a_document_reads_as_it_was_when_it_was_committed() {
    let mut sp = space::in_memory();
    let (page, blocks) = page_of(&mut sp, "Plan", &["one", "two", "three"]);
    let was = kb::page_blocks(&sp.web, &page).unwrap();
    assert!(review(&mut sp, &page).unwrap().draft, "never committed");

    let v = commit(&mut sp, &page, None, MAX, &ANN, "first").unwrap();
    let r = review(&mut sp, &page).unwrap();
    assert!(!r.draft);
    let c = r.committed.unwrap();
    assert_eq!((core_id(&c.version), c.author.as_str(), c.note.as_str()), (v, "ann", "first"));

    kb_edit::set_title(&mut sp, &page, "Plans", None).unwrap();
    kb_edit::edit(&mut sp, &blocks[1], 3, 0, " and a half").unwrap();
    let added = kb_edit::insert_block(&mut sp, &page, Some(blocks[1]), "").unwrap().block;
    kb_edit::edit(&mut sp, &added, 0, 0, "new").unwrap();
    kb_edit::edit(&mut sp, &blocks[2], 0, 5, "").unwrap();
    kb_edit::join_block(&mut sp, &page, &blocks[2]).unwrap();

    let at = shown(&mut sp, &page, &v).unwrap();
    assert_eq!(at.render, was);
    assert_eq!((at.card.title.as_str(), at.card.blocks), ("Plan", 3));
    assert!(review(&mut sp, &page).unwrap().draft);
    let now = kb::page_blocks(&sp.web, &page).unwrap();
    assert_eq!(
        told(&changes(Some(&at.render), &now)),
        ["Changed 0:-Plan-+Plans+", "Changed 1:two+ and a half+", "Added 0:+new+", "Removed 0:-three-"]
    );
    assert_eq!(told(&changes(None, &was)), ["Changed 0:+Plan+", "Added 0:+one+", "Added 0:+two+", "Added 0:+three+"]);
    assert!(changes(Some(&was), &was).is_empty());

    // Readers' cards and titles are the committed ones.
    let committed = committed_cards(&mut sp);
    assert_eq!(kb::canvas_as_of(&sp.web, &committed)[0].title, "Plan");
    assert_eq!(kb::page_tree_as_of(&sp.web, &committed)[0].title, "Plan");
    assert_eq!(kb::canvas(&sp.web)[0].title, "Plans");
}

#[test]
fn what_is_ready_stays_what_it_was() {
    let mut sp = space::in_memory();
    let (page, blocks) = page_of(&mut sp, "Plan", &["one"]);
    let v = mark_ready(&mut sp, &page, MAX, &ANN, "please").unwrap();
    kb_edit::edit(&mut sp, &blocks[0], 3, 0, " more").unwrap();
    let r = review(&mut sp, &page).unwrap();
    assert_eq!(core_id(&r.ready.as_ref().unwrap().version), v);
    assert!(r.committed.is_none());

    commit(&mut sp, &page, Some(v), MAX, &BOB, "").unwrap();
    let r = review(&mut sp, &page).unwrap();
    assert!(r.ready.is_none() && r.draft, "what was typed after is not in it");
    assert_eq!(shown(&mut sp, &page, &v).unwrap().render.leaves[0].text, "one");

    // Taken back; and a version nobody has is not committed.
    mark_ready(&mut sp, &page, MAX, &ANN, "").unwrap();
    withdraw(&mut sp, &page, &ANN).unwrap();
    assert!(review_of(&sp.web, &page).ready.is_none());
    assert!(commit(&mut sp, &page, Some(Id([7; 32])), MAX, &BOB, "").is_err());
    commit(&mut sp, &page, None, MAX, &BOB, "").unwrap();
    assert!(mark_ready(&mut sp, &page, MAX, &ANN, "").is_err(), "nothing new to commit");
    assert_eq!(review_of(&sp.web, &page).commits.len(), 2);
    // One too large for a message is refused, and nothing is logged.
    kb_edit::edit(&mut sp, &blocks[0], 0, 0, "x").unwrap();
    assert!(commit(&mut sp, &page, None, 100, &BOB, "").is_err());
    assert_eq!(review_of(&sp.web, &page).commits.len(), 2);
}

#[test]
fn comments_and_empty_lines_are_not_changes() {
    let mut sp = space::in_memory();
    let (page, blocks) = page_of(&mut sp, "Plan", &["one two", "three"]);
    let v = commit(&mut sp, &page, None, MAX, &ANN, "").unwrap();
    kb_edit::add_comment(&mut sp, &blocks[0], 0, 3).unwrap();
    kb_edit::insert_block(&mut sp, &page, Some(blocks[0]), "").unwrap();
    assert!(!review(&mut sp, &page).unwrap().draft);
    kb_edit::mark(&mut sp, &blocks[0], 0, 3, "bold", "on", true).unwrap();
    let old = shown(&mut sp, &page, &v).unwrap();
    assert_eq!(told(&changes(Some(&old.render), &kb::page_blocks(&sp.web, &page).unwrap())), ["Format 0:one two"]);
}

#[test]
fn a_version_waits_for_what_it_is_made_of() {
    let mut sp = space::in_memory();
    let (page, blocks) = page_of(&mut sp, "Plan", &["one"]);
    let before = sp.web.clone();
    kb_edit::edit(&mut sp, &blocks[0], 3, 0, " two").unwrap();
    let v = commit(&mut sp, &page, None, MAX, &ANN, "").unwrap();
    // The commit came, the edit it covers did not.
    let mut late = space::in_memory_with(before);
    let clock = late.web.clock();
    let groups = sp.web.deltas_for(&clock);
    for bytes in sp.web.artifacts_named(&groups, usize::MAX) {
        late.web.provide_artifact_bytes(bytes.to_vec());
    }
    let (first, rest): (Vec<_>, Vec<_>) =
        groups.into_iter().partition(|(kind, origin, _)| object_id(*kind, origin) != blocks[0]);
    let apply = |sp: &mut SpaceState, groups: Vec<hashseq::hashweb::DeltaGroup>| {
        for (kind, origin, nodes) in groups {
            let obj = if kind == KIND_SEQ { sp.web.create_seq(origin) } else { sp.web.create_kv(origin) };
            nodes.into_iter().for_each(|n| {
                sp.web.apply_to(obj, n).unwrap();
            });
        }
    };
    apply(&mut late, first);
    assert!(shown(&mut late, &page, &v).is_err());
    assert!(committed_cards(&mut late).is_empty(), "its card stays the draft's until then");
    assert!(review(&mut late, &page).unwrap().committed.is_some());
    apply(&mut late, rest);
    assert_eq!(shown(&mut late, &page, &v).unwrap().render.leaves[0].text, "one two");
}

#[test]
fn a_moved_block_is_told_as_moved() {
    let mut sp = space::in_memory();
    let (page, blocks) = page_of(&mut sp, "Plan", &["one", "two", "three", "four"]);
    let v = commit(&mut sp, &page, None, MAX, &ANN, "").unwrap();
    kb_edit::move_block(&mut sp, &page, &blocks[3], -1).unwrap();
    kb_edit::move_block(&mut sp, &page, &blocks[3], -1).unwrap();
    let old = shown(&mut sp, &page, &v).unwrap();
    assert_eq!(told(&changes(Some(&old.render), &kb::page_blocks(&sp.web, &page).unwrap())), ["Moved 1:four"]);
}

#[test]
fn words_keep_every_letter_of_both_texts() {
    use t::KbChangePart_Op as P;
    for (a, b) in [
        ("", ""),
        ("", "new"),
        ("the quick brown fox", "the slow brown fox jumps"),
        ("a, b, c", "a; c"),
        ("héllo wörld 😀", "héllo 😀 wörld"),
        ("x x x x", "x x"),
    ] {
        let parts = words(a, b);
        let side = |not: P| parts.iter().filter(|p| p.op != not).map(|p| p.text.as_str()).collect::<String>();
        assert_eq!((side(P::Added).as_str(), side(P::Removed).as_str()), (a, b));
    }
    assert_eq!(words("the quick fox", "the slow fox").len(), 4);
}

#[test]
fn a_table_is_in_the_version_with_every_cell() {
    let mut sp = space::in_memory();
    let (page, blocks) = page_of(&mut sp, "Plan", &[""]);
    kb_edit::insert_table(&mut sp, &blocks[0], 0).unwrap();
    let cells = |sp: &SpaceState| match &kb::page_blocks(&sp.web, &page).unwrap().leaves[0].embeds[0] {
        t::KbEmbed::Table(t) => t.rows.concat(),
        e => panic!("{e:?}"),
    };
    let table = match &kb::page_blocks(&sp.web, &page).unwrap().leaves[0].embeds[0] {
        t::KbEmbed::Table(t) => core_id(&t.payload),
        e => panic!("{e:?}"),
    };
    kb_edit::table_add_col(&mut sp, &table).unwrap();
    kb_edit::table_add_row(&mut sp, &table).unwrap();
    for (i, c) in cells(&sp).iter().enumerate() {
        let origins = kb::table_cells(&sp.web, &table).concat();
        open_seq(&mut sp, origins[i]);
        kb_edit::edit(&mut sp, &core_id(&c.obj), 0, 0, &format!("c{i}")).unwrap();
    }
    let was = kb::page_blocks(&sp.web, &page).unwrap();
    let v = commit(&mut sp, &page, None, MAX, &ANN, "").unwrap();
    let last = core_id(&cells(&sp).last().unwrap().obj);
    kb_edit::edit(&mut sp, &last, 0, 2, "changed").unwrap();
    assert_eq!(shown(&mut sp, &page, &v).unwrap().render, was);
    let told = told(&changes(Some(&was), &kb::page_blocks(&sp.web, &page).unwrap()));
    assert!(told.len() == 1 && told[0].ends_with("| -c8-+changed+"), "{told:?}");
}
