// hashweb_module_types.rs: the Rust types, codec and schema of the hashweb_module description,
// rendered by logos-sdk-gen from description format version 1. Do not edit.
#![allow(dead_code, missing_docs, missing_debug_implementations, missing_copy_implementations, non_camel_case_types, non_snake_case, non_upper_case_globals, unreachable_pub, unused_braces, unused_imports, unused_mut, unused_parens, unused_unsafe, unused_qualifications, unused_results, unused_variables, trivial_casts, trivial_numeric_casts, clippy::all, clippy::pedantic, clippy::nursery, clippy::restriction)]

/// The pins the description was described under.
#[rustfmt::skip]
pub static CONTEXT: ::logos_sdk::schema::Context = ::logos_sdk::schema::Context { spec_revision: "6cac8335af8cea0e5d4e2f9ccb2e584c5b27a7c2", commitment_model: "logos.commitment-model.2026-10", hash_profile: "logos.hash-profile.2026-08.choice-index", hash_suite: "logos.hash-suite.blake3-256", common_root: [0xfc, 0x3a, 0x35, 0x58, 0x91, 0x2d, 0x47, 0x4c, 0xdb, 0x37, 0xfb, 0xc4, 0xfe, 0xdd, 0x5b, 0x11, 0xdd, 0x78, 0x5d, 0x69, 0xe9, 0xc0, 0x33, 0xc7, 0xf9, 0xdc, 0x07, 0x7a, 0xc4, 0x90, 0x40, 0xca], c_mapping_revision: 4 };

/// The module hashweb_module's exported symbols, by kind, in order (INTERFACE §2.4, §2.6).
#[rustfmt::skip]
pub const EXPORTS: &[(&str, &str)] = &[("name", "logos_hashweb_module_MODULE_name"), ("init", "logos_hashweb_module_MODULE_init"), ("destroy", "logos_hashweb_module_MODULE_destroy"), ("call_surface", "logos_hashweb_module_MODULE_call_surface"), ("free", "logos_hashweb_module_MODULE_free"), ("dispatch", "logos_hashweb_module_MODULE_dispatch"), ("call", "logos_hashweb_module_CALL_hashweb_Announce_presence"), ("call", "logos_hashweb_module_CALL_hashweb_Apply_frame"), ("call", "logos_hashweb_module_CALL_hashweb_Constants"), ("call", "logos_hashweb_module_CALL_hashweb_Cursor_create"), ("call", "logos_hashweb_module_CALL_hashweb_Cursor_delete"), ("call", "logos_hashweb_module_CALL_hashweb_Cursor_drop"), ("call", "logos_hashweb_module_CALL_hashweb_Cursor_insert"), ("call", "logos_hashweb_module_CALL_hashweb_Cursor_move"), ("call", "logos_hashweb_module_CALL_hashweb_Cursor_position"), ("call", "logos_hashweb_module_CALL_hashweb_Delete_key"), ("call", "logos_hashweb_module_CALL_hashweb_Derive_id"), ("call", "logos_hashweb_module_CALL_hashweb_Element_at"), ("call", "logos_hashweb_module_CALL_hashweb_Insert_ref"), ("call", "logos_hashweb_module_CALL_hashweb_Join_space"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_add_comment"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_append_block"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_comments"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_create_page"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_delete_page"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_drop_block"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_drop_to_end"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_edit"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_insert_block"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_insert_image"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_insert_page_link"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_insert_table"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_join_block"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_make_heading"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_make_region"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_mark"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_move_block"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_move_page"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_open_page"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_page_blocks"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_page_dag"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_page_tree"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_paste_markdown"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_reply_comment"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_resolve_comment"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_set_block_kind"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_set_title"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_split_block"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_table_add_col"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_table_add_row"), ("call", "logos_hashweb_module_CALL_hashweb_Kb_unmark"), ("call", "logos_hashweb_module_CALL_hashweb_Keys"), ("call", "logos_hashweb_module_CALL_hashweb_Kv_objects"), ("call", "logos_hashweb_module_CALL_hashweb_Leave_space"), ("call", "logos_hashweb_module_CALL_hashweb_List_spaces"), ("call", "logos_hashweb_module_CALL_hashweb_Mark_range"), ("call", "logos_hashweb_module_CALL_hashweb_Marked_spans"), ("call", "logos_hashweb_module_CALL_hashweb_Move_element"), ("call", "logos_hashweb_module_CALL_hashweb_Object_kind"), ("call", "logos_hashweb_module_CALL_hashweb_Open_object"), ("call", "logos_hashweb_module_CALL_hashweb_Place"), ("call", "logos_hashweb_module_CALL_hashweb_Placement"), ("call", "logos_hashweb_module_CALL_hashweb_Position_of"), ("call", "logos_hashweb_module_CALL_hashweb_Presence"), ("call", "logos_hashweb_module_CALL_hashweb_Provide_bytes"), ("call", "logos_hashweb_module_CALL_hashweb_Put"), ("call", "logos_hashweb_module_CALL_hashweb_Read_key"), ("call", "logos_hashweb_module_CALL_hashweb_Resolve_artifact"), ("call", "logos_hashweb_module_CALL_hashweb_Resolve_bytes"), ("call", "logos_hashweb_module_CALL_hashweb_Set_offline"), ("call", "logos_hashweb_module_CALL_hashweb_Snapshot"), ("call", "logos_hashweb_module_CALL_hashweb_Space_status"), ("call", "logos_hashweb_module_CALL_hashweb_Status"), ("call", "logos_hashweb_module_CALL_hashweb_Text"), ("call", "logos_hashweb_module_CALL_hashweb_Text_insert"), ("call", "logos_hashweb_module_CALL_hashweb_Text_remove"), ("call", "logos_hashweb_module_CALL_hashweb_Unmark_range")];

#[rustfmt::skip]
pub mod hashweb {
use ::logos_sdk as sdk__;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnnouncePresenceRequest {
    pub space: Space,
    pub state: sdk__::typed::BoundedText<2, 4096>,
}
impl sdk__::typed::Encode for AnnouncePresenceRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "state"); sdk__::cbor::write_text(s__, (&self.state).as_str());  } }
impl sdk__::typed::FromValid for AnnouncePresenceRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, state: <sdk__::typed::BoundedText<2, 4096>>::new((v__.get("state")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for AnnouncePresenceRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.state); } }
impl sdk__::typed::Typed for AnnouncePresenceRequest { fn schema() -> &'static sdk__::schema::Node { &S__AnnouncePresenceRequest } }
pub static S__AnnouncePresenceRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__2);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AnnouncePresenceResponse {
    Map(AnnouncePresenceResponse_Map),
    MapFailure(AnnouncePresenceResponse_MapFailure),
}
impl sdk__::typed::Encode for AnnouncePresenceResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for AnnouncePresenceResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__AnnouncePresenceResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<AnnouncePresenceResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<AnnouncePresenceResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for AnnouncePresenceResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for AnnouncePresenceResponse { fn schema() -> &'static sdk__::schema::Node { &S__AnnouncePresenceResponse } }
pub static S__AnnouncePresenceResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__3, &P__7);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnnouncePresenceResponse_Map {
}
impl sdk__::typed::Encode for AnnouncePresenceResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for AnnouncePresenceResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for AnnouncePresenceResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for AnnouncePresenceResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__AnnouncePresenceResponse_Map } }
static S__AnnouncePresenceResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__8);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnnouncePresenceResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for AnnouncePresenceResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for AnnouncePresenceResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for AnnouncePresenceResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for AnnouncePresenceResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__AnnouncePresenceResponse_MapFailure } }
static S__AnnouncePresenceResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__9);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApplyFrameRequest {
    pub frame: sdk__::typed::BoundedBytes<1, 16777216>,
    pub space: Space,
}
impl sdk__::typed::Encode for ApplyFrameRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "frame"); sdk__::cbor::write_bytes(s__, (&self.frame).as_bytes()); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for ApplyFrameRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { frame: <sdk__::typed::BoundedBytes<1, 16777216>>::new((v__.get("frame")?).as_bytes()?).ok()?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for ApplyFrameRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.frame); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for ApplyFrameRequest { fn schema() -> &'static sdk__::schema::Node { &S__ApplyFrameRequest } }
pub static S__ApplyFrameRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__11);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApplyFrameResponse {
    Map(ApplyFrameResponse_Map),
    MapFailure(ApplyFrameResponse_MapFailure),
}
impl sdk__::typed::Encode for ApplyFrameResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for ApplyFrameResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__ApplyFrameResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<ApplyFrameResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<ApplyFrameResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for ApplyFrameResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for ApplyFrameResponse { fn schema() -> &'static sdk__::schema::Node { &S__ApplyFrameResponse } }
pub static S__ApplyFrameResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__12, &P__16);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApplyFrameResponse_Map {
}
impl sdk__::typed::Encode for ApplyFrameResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for ApplyFrameResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for ApplyFrameResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for ApplyFrameResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__ApplyFrameResponse_Map } }
static S__ApplyFrameResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__17);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApplyFrameResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for ApplyFrameResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for ApplyFrameResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for ApplyFrameResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for ApplyFrameResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__ApplyFrameResponse_MapFailure } }
static S__ApplyFrameResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__18);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConstantsRequest {
}
impl sdk__::typed::Encode for ConstantsRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for ConstantsRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for ConstantsRequest { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for ConstantsRequest { fn schema() -> &'static sdk__::schema::Node { &S__ConstantsRequest } }
pub static S__ConstantsRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__19);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConstantsResponse {
    pub kb_container_mark: Id,
    pub tombstone: Id,
}
impl sdk__::typed::Encode for ConstantsResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "tombstone"); sdk__::typed::Encode::encode(&self.tombstone, s__); sdk__::cbor::write_text(s__, "kb_container_mark"); sdk__::typed::Encode::encode(&self.kb_container_mark, s__);  } }
impl sdk__::typed::FromValid for ConstantsResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { kb_container_mark: <Id as sdk__::typed::FromValid>::from_valid(v__.get("kb_container_mark")?)?, tombstone: <Id as sdk__::typed::FromValid>::from_valid(v__.get("tombstone")?)?, }) } }
impl sdk__::wipe::Wipe for ConstantsResponse { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.kb_container_mark); sdk__::wipe::Wipe::wipe(&mut self.tombstone); } }
impl sdk__::typed::Typed for ConstantsResponse { fn schema() -> &'static sdk__::schema::Node { &S__ConstantsResponse } }
pub static S__ConstantsResponse: sdk__::schema::Node = sdk__::schema::Node::Map(&F__20);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cursor(pub u64);
impl sdk__::typed::Encode for Cursor { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_uint(s__, *(&self.0)); } }
impl sdk__::typed::FromValid for Cursor { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self((v__).as_u64()?)) } }
impl sdk__::wipe::Wipe for Cursor { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.0);} }
impl sdk__::typed::Typed for Cursor { fn schema() -> &'static sdk__::schema::Node { &S__Cursor } }
pub static S__Cursor: sdk__::schema::Node = sdk__::schema::Node::Uint(18446744073709551615);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorCreateRequest {
    pub index: u32,
    pub obj: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for CursorCreateRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index))); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for CursorCreateRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for CursorCreateRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.index); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for CursorCreateRequest { fn schema() -> &'static sdk__::schema::Node { &S__CursorCreateRequest } }
pub static S__CursorCreateRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__21);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CursorCreateResponse {
    MapCursor(CursorCreateResponse_MapCursor),
    MapFailure(CursorCreateResponse_MapFailure),
}
impl sdk__::typed::Encode for CursorCreateResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapCursor(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for CursorCreateResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__CursorCreateResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapCursor(<CursorCreateResponse_MapCursor as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<CursorCreateResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for CursorCreateResponse { fn wipe(&mut self) { match self { Self::MapCursor(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for CursorCreateResponse { fn schema() -> &'static sdk__::schema::Node { &S__CursorCreateResponse } }
pub static S__CursorCreateResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__22, &P__26);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorCreateResponse_MapCursor {
    pub cursor: Cursor,
}
impl sdk__::typed::Encode for CursorCreateResponse_MapCursor { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "cursor"); sdk__::typed::Encode::encode(&self.cursor, s__);  } }
impl sdk__::typed::FromValid for CursorCreateResponse_MapCursor { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { cursor: <Cursor as sdk__::typed::FromValid>::from_valid(v__.get("cursor")?)?, }) } }
impl sdk__::wipe::Wipe for CursorCreateResponse_MapCursor { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.cursor); } }
impl sdk__::typed::Typed for CursorCreateResponse_MapCursor { fn schema() -> &'static sdk__::schema::Node { &S__CursorCreateResponse_MapCursor } }
static S__CursorCreateResponse_MapCursor: sdk__::schema::Node = sdk__::schema::Node::Map(&F__27);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorCreateResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for CursorCreateResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for CursorCreateResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for CursorCreateResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for CursorCreateResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__CursorCreateResponse_MapFailure } }
static S__CursorCreateResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__28);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorDeleteRequest {
    pub backward: bool,
    pub count: u32,
    pub cursor: Cursor,
    pub space: Space,
}
impl sdk__::typed::Encode for CursorDeleteRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "count"); sdk__::cbor::write_uint(s__, u64::from(*(&self.count))); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "cursor"); sdk__::typed::Encode::encode(&self.cursor, s__); sdk__::cbor::write_text(s__, "backward"); sdk__::cbor::write_bool(s__, *(&self.backward));  } }
impl sdk__::typed::FromValid for CursorDeleteRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { backward: (v__.get("backward")?).as_bool()?, count: <u32>::try_from((v__.get("count")?).as_u64()?).ok()?, cursor: <Cursor as sdk__::typed::FromValid>::from_valid(v__.get("cursor")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for CursorDeleteRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.backward); sdk__::wipe::Wipe::wipe(&mut self.count); sdk__::wipe::Wipe::wipe(&mut self.cursor); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for CursorDeleteRequest { fn schema() -> &'static sdk__::schema::Node { &S__CursorDeleteRequest } }
pub static S__CursorDeleteRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__29);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CursorDeleteResponse {
    MapIndex(CursorDeleteResponse_MapIndex),
    MapFailure(CursorDeleteResponse_MapFailure),
}
impl sdk__::typed::Encode for CursorDeleteResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapIndex(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for CursorDeleteResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__CursorDeleteResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapIndex(<CursorDeleteResponse_MapIndex as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<CursorDeleteResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for CursorDeleteResponse { fn wipe(&mut self) { match self { Self::MapIndex(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for CursorDeleteResponse { fn schema() -> &'static sdk__::schema::Node { &S__CursorDeleteResponse } }
pub static S__CursorDeleteResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__30, &P__34);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorDeleteResponse_MapIndex {
    pub index: u32,
}
impl sdk__::typed::Encode for CursorDeleteResponse_MapIndex { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index)));  } }
impl sdk__::typed::FromValid for CursorDeleteResponse_MapIndex { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, }) } }
impl sdk__::wipe::Wipe for CursorDeleteResponse_MapIndex { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.index); } }
impl sdk__::typed::Typed for CursorDeleteResponse_MapIndex { fn schema() -> &'static sdk__::schema::Node { &S__CursorDeleteResponse_MapIndex } }
static S__CursorDeleteResponse_MapIndex: sdk__::schema::Node = sdk__::schema::Node::Map(&F__35);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorDeleteResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for CursorDeleteResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for CursorDeleteResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for CursorDeleteResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for CursorDeleteResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__CursorDeleteResponse_MapFailure } }
static S__CursorDeleteResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__36);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorDropRequest {
    pub cursor: Cursor,
    pub space: Space,
}
impl sdk__::typed::Encode for CursorDropRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "cursor"); sdk__::typed::Encode::encode(&self.cursor, s__);  } }
impl sdk__::typed::FromValid for CursorDropRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { cursor: <Cursor as sdk__::typed::FromValid>::from_valid(v__.get("cursor")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for CursorDropRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.cursor); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for CursorDropRequest { fn schema() -> &'static sdk__::schema::Node { &S__CursorDropRequest } }
pub static S__CursorDropRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__37);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CursorDropResponse {
    Map(CursorDropResponse_Map),
    MapFailure(CursorDropResponse_MapFailure),
}
impl sdk__::typed::Encode for CursorDropResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for CursorDropResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__CursorDropResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<CursorDropResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<CursorDropResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for CursorDropResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for CursorDropResponse { fn schema() -> &'static sdk__::schema::Node { &S__CursorDropResponse } }
pub static S__CursorDropResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__38, &P__42);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorDropResponse_Map {
}
impl sdk__::typed::Encode for CursorDropResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for CursorDropResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for CursorDropResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for CursorDropResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__CursorDropResponse_Map } }
static S__CursorDropResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__43);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorDropResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for CursorDropResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for CursorDropResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for CursorDropResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for CursorDropResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__CursorDropResponse_MapFailure } }
static S__CursorDropResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__44);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorInsertRequest {
    pub cursor: Cursor,
    pub space: Space,
    pub text: sdk__::typed::BoundedText<1, 1048576>,
}
impl sdk__::typed::Encode for CursorInsertRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "text"); sdk__::cbor::write_text(s__, (&self.text).as_str()); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "cursor"); sdk__::typed::Encode::encode(&self.cursor, s__);  } }
impl sdk__::typed::FromValid for CursorInsertRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { cursor: <Cursor as sdk__::typed::FromValid>::from_valid(v__.get("cursor")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, text: <sdk__::typed::BoundedText<1, 1048576>>::new((v__.get("text")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for CursorInsertRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.cursor); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.text); } }
impl sdk__::typed::Typed for CursorInsertRequest { fn schema() -> &'static sdk__::schema::Node { &S__CursorInsertRequest } }
pub static S__CursorInsertRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__46);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CursorInsertResponse {
    MapIndex(CursorInsertResponse_MapIndex),
    MapFailure(CursorInsertResponse_MapFailure),
}
impl sdk__::typed::Encode for CursorInsertResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapIndex(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for CursorInsertResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__CursorInsertResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapIndex(<CursorInsertResponse_MapIndex as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<CursorInsertResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for CursorInsertResponse { fn wipe(&mut self) { match self { Self::MapIndex(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for CursorInsertResponse { fn schema() -> &'static sdk__::schema::Node { &S__CursorInsertResponse } }
pub static S__CursorInsertResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__47, &P__51);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorInsertResponse_MapIndex {
    pub index: u32,
}
impl sdk__::typed::Encode for CursorInsertResponse_MapIndex { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index)));  } }
impl sdk__::typed::FromValid for CursorInsertResponse_MapIndex { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, }) } }
impl sdk__::wipe::Wipe for CursorInsertResponse_MapIndex { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.index); } }
impl sdk__::typed::Typed for CursorInsertResponse_MapIndex { fn schema() -> &'static sdk__::schema::Node { &S__CursorInsertResponse_MapIndex } }
static S__CursorInsertResponse_MapIndex: sdk__::schema::Node = sdk__::schema::Node::Map(&F__52);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorInsertResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for CursorInsertResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for CursorInsertResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for CursorInsertResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for CursorInsertResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__CursorInsertResponse_MapFailure } }
static S__CursorInsertResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__53);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorMoveRequest {
    pub cursor: Cursor,
    pub index: u32,
    pub space: Space,
}
impl sdk__::typed::Encode for CursorMoveRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index))); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "cursor"); sdk__::typed::Encode::encode(&self.cursor, s__);  } }
impl sdk__::typed::FromValid for CursorMoveRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { cursor: <Cursor as sdk__::typed::FromValid>::from_valid(v__.get("cursor")?)?, index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for CursorMoveRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.cursor); sdk__::wipe::Wipe::wipe(&mut self.index); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for CursorMoveRequest { fn schema() -> &'static sdk__::schema::Node { &S__CursorMoveRequest } }
pub static S__CursorMoveRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__54);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CursorMoveResponse {
    MapIndex(CursorMoveResponse_MapIndex),
    MapFailure(CursorMoveResponse_MapFailure),
}
impl sdk__::typed::Encode for CursorMoveResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapIndex(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for CursorMoveResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__CursorMoveResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapIndex(<CursorMoveResponse_MapIndex as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<CursorMoveResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for CursorMoveResponse { fn wipe(&mut self) { match self { Self::MapIndex(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for CursorMoveResponse { fn schema() -> &'static sdk__::schema::Node { &S__CursorMoveResponse } }
pub static S__CursorMoveResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__55, &P__59);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorMoveResponse_MapIndex {
    pub index: u32,
}
impl sdk__::typed::Encode for CursorMoveResponse_MapIndex { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index)));  } }
impl sdk__::typed::FromValid for CursorMoveResponse_MapIndex { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, }) } }
impl sdk__::wipe::Wipe for CursorMoveResponse_MapIndex { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.index); } }
impl sdk__::typed::Typed for CursorMoveResponse_MapIndex { fn schema() -> &'static sdk__::schema::Node { &S__CursorMoveResponse_MapIndex } }
static S__CursorMoveResponse_MapIndex: sdk__::schema::Node = sdk__::schema::Node::Map(&F__60);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorMoveResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for CursorMoveResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for CursorMoveResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for CursorMoveResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for CursorMoveResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__CursorMoveResponse_MapFailure } }
static S__CursorMoveResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__61);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorPositionRequest {
    pub cursor: Cursor,
    pub space: Space,
}
impl sdk__::typed::Encode for CursorPositionRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "cursor"); sdk__::typed::Encode::encode(&self.cursor, s__);  } }
impl sdk__::typed::FromValid for CursorPositionRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { cursor: <Cursor as sdk__::typed::FromValid>::from_valid(v__.get("cursor")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for CursorPositionRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.cursor); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for CursorPositionRequest { fn schema() -> &'static sdk__::schema::Node { &S__CursorPositionRequest } }
pub static S__CursorPositionRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__62);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CursorPositionResponse {
    MapIndex(CursorPositionResponse_MapIndex),
    MapFailure(CursorPositionResponse_MapFailure),
}
impl sdk__::typed::Encode for CursorPositionResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapIndex(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for CursorPositionResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__CursorPositionResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapIndex(<CursorPositionResponse_MapIndex as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<CursorPositionResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for CursorPositionResponse { fn wipe(&mut self) { match self { Self::MapIndex(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for CursorPositionResponse { fn schema() -> &'static sdk__::schema::Node { &S__CursorPositionResponse } }
pub static S__CursorPositionResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__63, &P__67);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorPositionResponse_MapIndex {
    pub index: u32,
}
impl sdk__::typed::Encode for CursorPositionResponse_MapIndex { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index)));  } }
impl sdk__::typed::FromValid for CursorPositionResponse_MapIndex { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, }) } }
impl sdk__::wipe::Wipe for CursorPositionResponse_MapIndex { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.index); } }
impl sdk__::typed::Typed for CursorPositionResponse_MapIndex { fn schema() -> &'static sdk__::schema::Node { &S__CursorPositionResponse_MapIndex } }
static S__CursorPositionResponse_MapIndex: sdk__::schema::Node = sdk__::schema::Node::Map(&F__68);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorPositionResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for CursorPositionResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for CursorPositionResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for CursorPositionResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for CursorPositionResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__CursorPositionResponse_MapFailure } }
static S__CursorPositionResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__69);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteKeyRequest {
    pub key: sdk__::typed::BoundedText<0, 65536>,
    pub obj: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for DeleteKeyRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "key"); sdk__::cbor::write_text(s__, (&self.key).as_str()); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for DeleteKeyRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { key: <sdk__::typed::BoundedText<0, 65536>>::new((v__.get("key")?).as_str()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for DeleteKeyRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.key); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for DeleteKeyRequest { fn schema() -> &'static sdk__::schema::Node { &S__DeleteKeyRequest } }
pub static S__DeleteKeyRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__71);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeleteKeyResponse {
    MapOp(DeleteKeyResponse_MapOp),
    MapFailure(DeleteKeyResponse_MapFailure),
}
impl sdk__::typed::Encode for DeleteKeyResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapOp(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for DeleteKeyResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__DeleteKeyResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapOp(<DeleteKeyResponse_MapOp as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<DeleteKeyResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for DeleteKeyResponse { fn wipe(&mut self) { match self { Self::MapOp(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for DeleteKeyResponse { fn schema() -> &'static sdk__::schema::Node { &S__DeleteKeyResponse } }
pub static S__DeleteKeyResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__72, &P__76);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteKeyResponse_MapOp {
    pub op: Id,
}
impl sdk__::typed::Encode for DeleteKeyResponse_MapOp { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "op"); sdk__::typed::Encode::encode(&self.op, s__);  } }
impl sdk__::typed::FromValid for DeleteKeyResponse_MapOp { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { op: <Id as sdk__::typed::FromValid>::from_valid(v__.get("op")?)?, }) } }
impl sdk__::wipe::Wipe for DeleteKeyResponse_MapOp { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.op); } }
impl sdk__::typed::Typed for DeleteKeyResponse_MapOp { fn schema() -> &'static sdk__::schema::Node { &S__DeleteKeyResponse_MapOp } }
static S__DeleteKeyResponse_MapOp: sdk__::schema::Node = sdk__::schema::Node::Map(&F__77);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteKeyResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for DeleteKeyResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for DeleteKeyResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for DeleteKeyResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for DeleteKeyResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__DeleteKeyResponse_MapFailure } }
static S__DeleteKeyResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__78);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeriveIdRequest {
    pub kind: Kind,
    pub origin: Id,
}
impl sdk__::typed::Encode for DeriveIdRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "kind"); sdk__::typed::Encode::encode(&self.kind, s__); sdk__::cbor::write_text(s__, "origin"); sdk__::typed::Encode::encode(&self.origin, s__);  } }
impl sdk__::typed::FromValid for DeriveIdRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { kind: <Kind as sdk__::typed::FromValid>::from_valid(v__.get("kind")?)?, origin: <Id as sdk__::typed::FromValid>::from_valid(v__.get("origin")?)?, }) } }
impl sdk__::wipe::Wipe for DeriveIdRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.kind); sdk__::wipe::Wipe::wipe(&mut self.origin); } }
impl sdk__::typed::Typed for DeriveIdRequest { fn schema() -> &'static sdk__::schema::Node { &S__DeriveIdRequest } }
pub static S__DeriveIdRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__79);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeriveIdResponse {
    pub obj: Id,
}
impl sdk__::typed::Encode for DeriveIdResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__);  } }
impl sdk__::typed::FromValid for DeriveIdResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, }) } }
impl sdk__::wipe::Wipe for DeriveIdResponse { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.obj); } }
impl sdk__::typed::Typed for DeriveIdResponse { fn schema() -> &'static sdk__::schema::Node { &S__DeriveIdResponse } }
pub static S__DeriveIdResponse: sdk__::schema::Node = sdk__::schema::Node::Map(&F__80);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ElementAtRequest {
    pub index: u32,
    pub obj: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for ElementAtRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index))); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for ElementAtRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for ElementAtRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.index); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for ElementAtRequest { fn schema() -> &'static sdk__::schema::Node { &S__ElementAtRequest } }
pub static S__ElementAtRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__81);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ElementAtResponse {
    MapFailure(ElementAtResponse_MapFailure),
    Map(ElementAtResponse_Map),
}
impl sdk__::typed::Encode for ElementAtResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for ElementAtResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__ElementAtResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<ElementAtResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::Map(<ElementAtResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for ElementAtResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for ElementAtResponse { fn schema() -> &'static sdk__::schema::Node { &S__ElementAtResponse } }
pub static S__ElementAtResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__82, &P__86);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ElementAtResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for ElementAtResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for ElementAtResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for ElementAtResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for ElementAtResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__ElementAtResponse_MapFailure } }
static S__ElementAtResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__87);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ElementAtResponse_Map {
    pub element: ::core::option::Option<Id>,
    pub payload: ::core::option::Option<Id>,
}
impl sdk__::typed::Encode for ElementAtResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize + usize::from(self.element.is_some()) + usize::from(self.payload.is_some())); if let ::core::option::Option::Some(x1__) = &self.element { sdk__::cbor::write_text(s__, "element"); sdk__::typed::Encode::encode(x1__, s__); } if let ::core::option::Option::Some(x1__) = &self.payload { sdk__::cbor::write_text(s__, "payload"); sdk__::typed::Encode::encode(x1__, s__); }  } }
impl sdk__::typed::FromValid for ElementAtResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { element: match v__.get("element") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Id as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, payload: match v__.get("payload") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Id as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for ElementAtResponse_Map { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.element { sdk__::wipe::Wipe::wipe(x1__); } self.element = ::core::option::Option::None; if let ::core::option::Option::Some(x1__) = &mut self.payload { sdk__::wipe::Wipe::wipe(x1__); } self.payload = ::core::option::Option::None; } }
impl sdk__::typed::Typed for ElementAtResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__ElementAtResponse_Map } }
static S__ElementAtResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__88);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub code: FailureCode,
    pub detail: ::core::option::Option<sdk__::typed::BoundedText<1, 512>>,
}
impl sdk__::typed::Encode for Failure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize + usize::from(self.detail.is_some())); sdk__::cbor::write_text(s__, "code"); sdk__::typed::Encode::encode(&self.code, s__); if let ::core::option::Option::Some(x1__) = &self.detail { sdk__::cbor::write_text(s__, "detail"); sdk__::cbor::write_text(s__, (x1__).as_str()); }  } }
impl sdk__::typed::FromValid for Failure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { code: <FailureCode as sdk__::typed::FromValid>::from_valid(v__.get("code")?)?, detail: match v__.get("detail") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<sdk__::typed::BoundedText<1, 512>>::new((x1__).as_str()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for Failure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.code); if let ::core::option::Option::Some(x1__) = &mut self.detail { sdk__::wipe::Wipe::wipe(x1__); } self.detail = ::core::option::Option::None; } }
impl sdk__::typed::Typed for Failure { fn schema() -> &'static sdk__::schema::Node { &S__Failure } }
pub static S__Failure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__90);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FailureCode {
    Failed,
    NotFound,
    TooLarge,
    NotJoined,
    OutOfRange,
    InvalidArgument,
}
impl sdk__::typed::Encode for FailureCode { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Failed => { sdk__::cbor::write_text(s__, "failed"); } Self::NotFound => { sdk__::cbor::write_text(s__, "not-found"); } Self::TooLarge => { sdk__::cbor::write_text(s__, "too-large"); } Self::NotJoined => { sdk__::cbor::write_text(s__, "not-joined"); } Self::OutOfRange => { sdk__::cbor::write_text(s__, "out-of-range"); } Self::InvalidArgument => { sdk__::cbor::write_text(s__, "invalid-argument"); } } } }
impl sdk__::typed::FromValid for FailureCode { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__FailureCode, v__)? { 0 => ::core::option::Option::Some(Self::Failed), 1 => ::core::option::Option::Some(Self::NotFound), 2 => ::core::option::Option::Some(Self::TooLarge), 3 => ::core::option::Option::Some(Self::NotJoined), 4 => ::core::option::Option::Some(Self::OutOfRange), 5 => ::core::option::Option::Some(Self::InvalidArgument), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for FailureCode { fn wipe(&mut self) { match self { Self::Failed => {} Self::NotFound => {} Self::TooLarge => {} Self::NotJoined => {} Self::OutOfRange => {} Self::InvalidArgument => {} }} }
impl sdk__::typed::Typed for FailureCode { fn schema() -> &'static sdk__::schema::Node { &S__FailureCode } }
pub static S__FailureCode: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__97, &P__105);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameEvent {
    pub frame: ::std::vec::Vec<u8>,
    pub space: Space,
}
impl sdk__::typed::Encode for FrameEvent { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "frame"); sdk__::cbor::write_bytes(s__, &self.frame); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for FrameEvent { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { frame: (v__.get("frame")?).as_bytes()?.to_vec(), space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for FrameEvent { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.frame); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for FrameEvent { fn schema() -> &'static sdk__::schema::Node { &S__FrameEvent } }
impl sdk__::provider::Event for FrameEvent { const EVENT_ID: &'static ::core::ffi::CStr = c"hashweb.frame_event"; }
pub static S__FrameEvent: sdk__::schema::Node = sdk__::schema::Node::Map(&F__106);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Id(pub [u8; 32]);
impl sdk__::typed::Encode for Id { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_bytes(s__, &self.0); } }
impl sdk__::typed::FromValid for Id { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self(<[u8; 32]>::try_from((v__).as_bytes()?).ok()?)) } }
impl sdk__::wipe::Wipe for Id { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.0);} }
impl sdk__::typed::Typed for Id { fn schema() -> &'static sdk__::schema::Node { &S__Id } }
pub static S__Id: sdk__::schema::Node = sdk__::schema::Node::Bytes(sdk__::schema::Size { min: 32, max: 32 });
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InsertRefRequest {
    pub index: u32,
    pub obj: Id,
    pub r#ref: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for InsertRefRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "ref"); sdk__::typed::Encode::encode(&self.r#ref, s__); sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index))); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for InsertRefRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, r#ref: <Id as sdk__::typed::FromValid>::from_valid(v__.get("ref")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for InsertRefRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.index); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.r#ref); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for InsertRefRequest { fn schema() -> &'static sdk__::schema::Node { &S__InsertRefRequest } }
pub static S__InsertRefRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__107);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InsertRefResponse {
    MapAtom(InsertRefResponse_MapAtom),
    MapFailure(InsertRefResponse_MapFailure),
}
impl sdk__::typed::Encode for InsertRefResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapAtom(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for InsertRefResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__InsertRefResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapAtom(<InsertRefResponse_MapAtom as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<InsertRefResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for InsertRefResponse { fn wipe(&mut self) { match self { Self::MapAtom(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for InsertRefResponse { fn schema() -> &'static sdk__::schema::Node { &S__InsertRefResponse } }
pub static S__InsertRefResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__108, &P__112);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InsertRefResponse_MapAtom {
    pub atom: Id,
}
impl sdk__::typed::Encode for InsertRefResponse_MapAtom { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "atom"); sdk__::typed::Encode::encode(&self.atom, s__);  } }
impl sdk__::typed::FromValid for InsertRefResponse_MapAtom { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { atom: <Id as sdk__::typed::FromValid>::from_valid(v__.get("atom")?)?, }) } }
impl sdk__::wipe::Wipe for InsertRefResponse_MapAtom { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.atom); } }
impl sdk__::typed::Typed for InsertRefResponse_MapAtom { fn schema() -> &'static sdk__::schema::Node { &S__InsertRefResponse_MapAtom } }
static S__InsertRefResponse_MapAtom: sdk__::schema::Node = sdk__::schema::Node::Map(&F__113);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InsertRefResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for InsertRefResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for InsertRefResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for InsertRefResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for InsertRefResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__InsertRefResponse_MapFailure } }
static S__InsertRefResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__114);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinSpaceRequest {
    pub space: Space,
}
impl sdk__::typed::Encode for JoinSpaceRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for JoinSpaceRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for JoinSpaceRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for JoinSpaceRequest { fn schema() -> &'static sdk__::schema::Node { &S__JoinSpaceRequest } }
pub static S__JoinSpaceRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__115);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinSpaceResponse {
    Map(JoinSpaceResponse_Map),
    MapFailure(JoinSpaceResponse_MapFailure),
}
impl sdk__::typed::Encode for JoinSpaceResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for JoinSpaceResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__JoinSpaceResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<JoinSpaceResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<JoinSpaceResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for JoinSpaceResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for JoinSpaceResponse { fn schema() -> &'static sdk__::schema::Node { &S__JoinSpaceResponse } }
pub static S__JoinSpaceResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__116, &P__120);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinSpaceResponse_Map {
}
impl sdk__::typed::Encode for JoinSpaceResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for JoinSpaceResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for JoinSpaceResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for JoinSpaceResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__JoinSpaceResponse_Map } }
static S__JoinSpaceResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__121);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinSpaceResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for JoinSpaceResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for JoinSpaceResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for JoinSpaceResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for JoinSpaceResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__JoinSpaceResponse_MapFailure } }
static S__JoinSpaceResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__122);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbAddCommentRequest {
    pub block: Id,
    pub end: u32,
    pub space: Space,
    pub start: u32,
}
impl sdk__::typed::Encode for KbAddCommentRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "end"); sdk__::cbor::write_uint(s__, u64::from(*(&self.end))); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "start"); sdk__::cbor::write_uint(s__, u64::from(*(&self.start)));  } }
impl sdk__::typed::FromValid for KbAddCommentRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, end: <u32>::try_from((v__.get("end")?).as_u64()?).ok()?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, start: <u32>::try_from((v__.get("start")?).as_u64()?).ok()?, }) } }
impl sdk__::wipe::Wipe for KbAddCommentRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.end); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.start); } }
impl sdk__::typed::Typed for KbAddCommentRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbAddCommentRequest } }
pub static S__KbAddCommentRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__123);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbAddCommentResponse {
    MapTag(KbAddCommentResponse_MapTag),
    MapFailure(KbAddCommentResponse_MapFailure),
}
impl sdk__::typed::Encode for KbAddCommentResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapTag(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbAddCommentResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbAddCommentResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapTag(<KbAddCommentResponse_MapTag as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbAddCommentResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbAddCommentResponse { fn wipe(&mut self) { match self { Self::MapTag(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbAddCommentResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbAddCommentResponse } }
pub static S__KbAddCommentResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__124, &P__128);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbAddCommentResponse_MapTag {
    pub tag: Id,
}
impl sdk__::typed::Encode for KbAddCommentResponse_MapTag { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "tag"); sdk__::typed::Encode::encode(&self.tag, s__);  } }
impl sdk__::typed::FromValid for KbAddCommentResponse_MapTag { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { tag: <Id as sdk__::typed::FromValid>::from_valid(v__.get("tag")?)?, }) } }
impl sdk__::wipe::Wipe for KbAddCommentResponse_MapTag { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.tag); } }
impl sdk__::typed::Typed for KbAddCommentResponse_MapTag { fn schema() -> &'static sdk__::schema::Node { &S__KbAddCommentResponse_MapTag } }
static S__KbAddCommentResponse_MapTag: sdk__::schema::Node = sdk__::schema::Node::Map(&F__129);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbAddCommentResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbAddCommentResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbAddCommentResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbAddCommentResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbAddCommentResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbAddCommentResponse_MapFailure } }
static S__KbAddCommentResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__130);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbAppendBlockRequest {
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbAppendBlockRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbAppendBlockRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbAppendBlockRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbAppendBlockRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbAppendBlockRequest } }
pub static S__KbAppendBlockRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__131);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbAppendBlockResponse {
    MapFocus(KbAppendBlockResponse_MapFocus),
    MapFailure(KbAppendBlockResponse_MapFailure),
}
impl sdk__::typed::Encode for KbAppendBlockResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFocus(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbAppendBlockResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbAppendBlockResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFocus(<KbAppendBlockResponse_MapFocus as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbAppendBlockResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbAppendBlockResponse { fn wipe(&mut self) { match self { Self::MapFocus(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbAppendBlockResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbAppendBlockResponse } }
pub static S__KbAppendBlockResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__132, &P__136);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbAppendBlockResponse_MapFocus {
    pub focus: KbFocus,
}
impl sdk__::typed::Encode for KbAppendBlockResponse_MapFocus { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "focus"); sdk__::typed::Encode::encode(&self.focus, s__);  } }
impl sdk__::typed::FromValid for KbAppendBlockResponse_MapFocus { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { focus: <KbFocus as sdk__::typed::FromValid>::from_valid(v__.get("focus")?)?, }) } }
impl sdk__::wipe::Wipe for KbAppendBlockResponse_MapFocus { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.focus); } }
impl sdk__::typed::Typed for KbAppendBlockResponse_MapFocus { fn schema() -> &'static sdk__::schema::Node { &S__KbAppendBlockResponse_MapFocus } }
static S__KbAppendBlockResponse_MapFocus: sdk__::schema::Node = sdk__::schema::Node::Map(&F__137);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbAppendBlockResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbAppendBlockResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbAppendBlockResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbAppendBlockResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbAppendBlockResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbAppendBlockResponse_MapFailure } }
static S__KbAppendBlockResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__138);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbBlock {
    pub atom: Id,
    pub conflicted: bool,
    pub depth: u32,
    pub obj: Id,
    pub origin: Id,
    pub parent_obj: Id,
    pub parent_origin: Id,
    pub raw_idx: u32,
}
impl sdk__::typed::Encode for KbBlock { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 8usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "atom"); sdk__::typed::Encode::encode(&self.atom, s__); sdk__::cbor::write_text(s__, "depth"); sdk__::cbor::write_uint(s__, u64::from(*(&self.depth))); sdk__::cbor::write_text(s__, "origin"); sdk__::typed::Encode::encode(&self.origin, s__); sdk__::cbor::write_text(s__, "raw_idx"); sdk__::cbor::write_uint(s__, u64::from(*(&self.raw_idx))); sdk__::cbor::write_text(s__, "conflicted"); sdk__::cbor::write_bool(s__, *(&self.conflicted)); sdk__::cbor::write_text(s__, "parent_obj"); sdk__::typed::Encode::encode(&self.parent_obj, s__); sdk__::cbor::write_text(s__, "parent_origin"); sdk__::typed::Encode::encode(&self.parent_origin, s__);  } }
impl sdk__::typed::FromValid for KbBlock { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { atom: <Id as sdk__::typed::FromValid>::from_valid(v__.get("atom")?)?, conflicted: (v__.get("conflicted")?).as_bool()?, depth: <u32>::try_from((v__.get("depth")?).as_u64()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, origin: <Id as sdk__::typed::FromValid>::from_valid(v__.get("origin")?)?, parent_obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("parent_obj")?)?, parent_origin: <Id as sdk__::typed::FromValid>::from_valid(v__.get("parent_origin")?)?, raw_idx: <u32>::try_from((v__.get("raw_idx")?).as_u64()?).ok()?, }) } }
impl sdk__::wipe::Wipe for KbBlock { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.atom); sdk__::wipe::Wipe::wipe(&mut self.conflicted); sdk__::wipe::Wipe::wipe(&mut self.depth); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.origin); sdk__::wipe::Wipe::wipe(&mut self.parent_obj); sdk__::wipe::Wipe::wipe(&mut self.parent_origin); sdk__::wipe::Wipe::wipe(&mut self.raw_idx); } }
impl sdk__::typed::Typed for KbBlock { fn schema() -> &'static sdk__::schema::Node { &S__KbBlock } }
pub static S__KbBlock: sdk__::schema::Node = sdk__::schema::Node::Map(&F__139);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbCell {
    pub obj: Id,
    pub text: ::std::string::String,
}
impl sdk__::typed::Encode for KbCell { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "text"); sdk__::cbor::write_text(s__, &self.text);  } }
impl sdk__::typed::FromValid for KbCell { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, text: ::std::string::String::from((v__.get("text")?).as_str()?), }) } }
impl sdk__::wipe::Wipe for KbCell { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.text); } }
impl sdk__::typed::Typed for KbCell { fn schema() -> &'static sdk__::schema::Node { &S__KbCell } }
pub static S__KbCell: sdk__::schema::Node = sdk__::schema::Node::Map(&F__140);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbCommentsRequest {
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbCommentsRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbCommentsRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbCommentsRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbCommentsRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbCommentsRequest } }
pub static S__KbCommentsRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__141);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbCommentsResponse {
    MapFailure(KbCommentsResponse_MapFailure),
    MapThreads(KbCommentsResponse_MapThreads),
}
impl sdk__::typed::Encode for KbCommentsResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapThreads(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbCommentsResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbCommentsResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<KbCommentsResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapThreads(<KbCommentsResponse_MapThreads as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbCommentsResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapThreads(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbCommentsResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbCommentsResponse } }
pub static S__KbCommentsResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__142, &P__146);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbCommentsResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbCommentsResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbCommentsResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbCommentsResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbCommentsResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbCommentsResponse_MapFailure } }
static S__KbCommentsResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__147);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbCommentsResponse_MapThreads {
    pub threads: ::std::vec::Vec<KbThread>,
}
impl sdk__::typed::Encode for KbCommentsResponse_MapThreads { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "threads"); { let l1__ = &self.threads; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } }  } }
impl sdk__::typed::FromValid for KbCommentsResponse_MapThreads { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { threads: { let xs1__ = (v__.get("threads")?).as_array()?; let mut o1__: ::std::vec::Vec<KbThread> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<KbThread as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, }) } }
impl sdk__::wipe::Wipe for KbCommentsResponse_MapThreads { fn wipe(&mut self) { { let l1__ = &mut self.threads; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for KbCommentsResponse_MapThreads { fn schema() -> &'static sdk__::schema::Node { &S__KbCommentsResponse_MapThreads } }
static S__KbCommentsResponse_MapThreads: sdk__::schema::Node = sdk__::schema::Node::Map(&F__149);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbCreatePageRequest {
    pub parent: ::core::option::Option<Id>,
    pub space: Space,
}
impl sdk__::typed::Encode for KbCreatePageRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize + usize::from(self.parent.is_some())); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); if let ::core::option::Option::Some(x1__) = &self.parent { sdk__::cbor::write_text(s__, "parent"); sdk__::typed::Encode::encode(x1__, s__); }  } }
impl sdk__::typed::FromValid for KbCreatePageRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { parent: match v__.get("parent") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Id as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbCreatePageRequest { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.parent { sdk__::wipe::Wipe::wipe(x1__); } self.parent = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbCreatePageRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbCreatePageRequest } }
pub static S__KbCreatePageRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__150);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbCreatePageResponse {
    MapPage(KbCreatePageResponse_MapPage),
    MapFailure(KbCreatePageResponse_MapFailure),
}
impl sdk__::typed::Encode for KbCreatePageResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapPage(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbCreatePageResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbCreatePageResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapPage(<KbCreatePageResponse_MapPage as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbCreatePageResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbCreatePageResponse { fn wipe(&mut self) { match self { Self::MapPage(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbCreatePageResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbCreatePageResponse } }
pub static S__KbCreatePageResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__151, &P__155);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbCreatePageResponse_MapPage {
    pub page: Id,
}
impl sdk__::typed::Encode for KbCreatePageResponse_MapPage { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__);  } }
impl sdk__::typed::FromValid for KbCreatePageResponse_MapPage { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, }) } }
impl sdk__::wipe::Wipe for KbCreatePageResponse_MapPage { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.page); } }
impl sdk__::typed::Typed for KbCreatePageResponse_MapPage { fn schema() -> &'static sdk__::schema::Node { &S__KbCreatePageResponse_MapPage } }
static S__KbCreatePageResponse_MapPage: sdk__::schema::Node = sdk__::schema::Node::Map(&F__156);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbCreatePageResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbCreatePageResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbCreatePageResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbCreatePageResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbCreatePageResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbCreatePageResponse_MapFailure } }
static S__KbCreatePageResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__157);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbDag {
    pub nodes: ::std::vec::Vec<KbDagNode>,
    pub objects: ::std::vec::Vec<KbDagObject>,
    pub total: u32,
    pub truncated: bool,
}
impl sdk__::typed::Encode for KbDag { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "nodes"); { let l1__ = &self.nodes; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } } sdk__::cbor::write_text(s__, "total"); sdk__::cbor::write_uint(s__, u64::from(*(&self.total))); sdk__::cbor::write_text(s__, "objects"); { let l1__ = &self.objects; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } } sdk__::cbor::write_text(s__, "truncated"); sdk__::cbor::write_bool(s__, *(&self.truncated));  } }
impl sdk__::typed::FromValid for KbDag { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { nodes: { let xs1__ = (v__.get("nodes")?).as_array()?; let mut o1__: ::std::vec::Vec<KbDagNode> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<KbDagNode as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, objects: { let xs1__ = (v__.get("objects")?).as_array()?; let mut o1__: ::std::vec::Vec<KbDagObject> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<KbDagObject as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, total: <u32>::try_from((v__.get("total")?).as_u64()?).ok()?, truncated: (v__.get("truncated")?).as_bool()?, }) } }
impl sdk__::wipe::Wipe for KbDag { fn wipe(&mut self) { { let l1__ = &mut self.nodes; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } { let l1__ = &mut self.objects; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } sdk__::wipe::Wipe::wipe(&mut self.total); sdk__::wipe::Wipe::wipe(&mut self.truncated); } }
impl sdk__::typed::Typed for KbDag { fn schema() -> &'static sdk__::schema::Node { &S__KbDag } }
pub static S__KbDag: sdk__::schema::Node = sdk__::schema::Node::Map(&F__160);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbDagNode {
    pub count: ::core::option::Option<u32>,
    pub id: Id,
    pub label: sdk__::typed::BoundedText<0, 256>,
    pub layer: sdk__::typed::BoundedText<1, 16>,
    pub named: ::std::vec::Vec<u32>,
    pub obj: u32,
    pub op: sdk__::typed::BoundedText<1, 16>,
    pub opens: ::core::option::Option<u32>,
    pub pins: ::std::vec::Vec<u32>,
    pub places: ::core::option::Option<u32>,
}
impl sdk__::typed::Encode for KbDagNode { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 7usize + usize::from(self.count.is_some()) + usize::from(self.opens.is_some()) + usize::from(self.places.is_some())); sdk__::cbor::write_text(s__, "id"); sdk__::typed::Encode::encode(&self.id, s__); sdk__::cbor::write_text(s__, "op"); sdk__::cbor::write_text(s__, (&self.op).as_str()); sdk__::cbor::write_text(s__, "obj"); sdk__::cbor::write_uint(s__, u64::from(*(&self.obj))); sdk__::cbor::write_text(s__, "pins"); { let l1__ = &self.pins; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::cbor::write_uint(s__, u64::from(*(x1__))); } } if let ::core::option::Option::Some(x1__) = &self.count { sdk__::cbor::write_text(s__, "count"); sdk__::cbor::write_uint(s__, u64::from(*(x1__))); } sdk__::cbor::write_text(s__, "label"); sdk__::cbor::write_text(s__, (&self.label).as_str()); sdk__::cbor::write_text(s__, "layer"); sdk__::cbor::write_text(s__, (&self.layer).as_str()); sdk__::cbor::write_text(s__, "named"); { let l1__ = &self.named; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::cbor::write_uint(s__, u64::from(*(x1__))); } } if let ::core::option::Option::Some(x1__) = &self.opens { sdk__::cbor::write_text(s__, "opens"); sdk__::cbor::write_uint(s__, u64::from(*(x1__))); } if let ::core::option::Option::Some(x1__) = &self.places { sdk__::cbor::write_text(s__, "places"); sdk__::cbor::write_uint(s__, u64::from(*(x1__))); }  } }
impl sdk__::typed::FromValid for KbDagNode { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { count: match v__.get("count") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<u32>::try_from((x1__).as_u64()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, id: <Id as sdk__::typed::FromValid>::from_valid(v__.get("id")?)?, label: <sdk__::typed::BoundedText<0, 256>>::new((v__.get("label")?).as_str()?).ok()?, layer: <sdk__::typed::BoundedText<1, 16>>::new((v__.get("layer")?).as_str()?).ok()?, named: { let xs1__ = (v__.get("named")?).as_array()?; let mut o1__: ::std::vec::Vec<u32> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<u32>::try_from((x1__).as_u64()?).ok()?); } o1__ }, obj: <u32>::try_from((v__.get("obj")?).as_u64()?).ok()?, op: <sdk__::typed::BoundedText<1, 16>>::new((v__.get("op")?).as_str()?).ok()?, opens: match v__.get("opens") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<u32>::try_from((x1__).as_u64()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, pins: { let xs1__ = (v__.get("pins")?).as_array()?; let mut o1__: ::std::vec::Vec<u32> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<u32>::try_from((x1__).as_u64()?).ok()?); } o1__ }, places: match v__.get("places") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<u32>::try_from((x1__).as_u64()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for KbDagNode { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.count { sdk__::wipe::Wipe::wipe(x1__); } self.count = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.id); sdk__::wipe::Wipe::wipe(&mut self.label); sdk__::wipe::Wipe::wipe(&mut self.layer); { let l1__ = &mut self.named; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.op); if let ::core::option::Option::Some(x1__) = &mut self.opens { sdk__::wipe::Wipe::wipe(x1__); } self.opens = ::core::option::Option::None; { let l1__ = &mut self.pins; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } if let ::core::option::Option::Some(x1__) = &mut self.places { sdk__::wipe::Wipe::wipe(x1__); } self.places = ::core::option::Option::None; } }
impl sdk__::typed::Typed for KbDagNode { fn schema() -> &'static sdk__::schema::Node { &S__KbDagNode } }
pub static S__KbDagNode: sdk__::schema::Node = sdk__::schema::Node::Map(&F__166);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbDagObject {
    pub label: sdk__::typed::BoundedText<0, 256>,
    pub layer: sdk__::typed::BoundedText<1, 16>,
    pub obj: Id,
}
impl sdk__::typed::Encode for KbDagObject { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "label"); sdk__::cbor::write_text(s__, (&self.label).as_str()); sdk__::cbor::write_text(s__, "layer"); sdk__::cbor::write_text(s__, (&self.layer).as_str());  } }
impl sdk__::typed::FromValid for KbDagObject { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { label: <sdk__::typed::BoundedText<0, 256>>::new((v__.get("label")?).as_str()?).ok()?, layer: <sdk__::typed::BoundedText<1, 16>>::new((v__.get("layer")?).as_str()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, }) } }
impl sdk__::wipe::Wipe for KbDagObject { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.label); sdk__::wipe::Wipe::wipe(&mut self.layer); sdk__::wipe::Wipe::wipe(&mut self.obj); } }
impl sdk__::typed::Typed for KbDagObject { fn schema() -> &'static sdk__::schema::Node { &S__KbDagObject } }
pub static S__KbDagObject: sdk__::schema::Node = sdk__::schema::Node::Map(&F__169);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbDeletePageRequest {
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbDeletePageRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbDeletePageRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbDeletePageRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbDeletePageRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbDeletePageRequest } }
pub static S__KbDeletePageRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__170);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbDeletePageResponse {
    Map(KbDeletePageResponse_Map),
    MapFailure(KbDeletePageResponse_MapFailure),
}
impl sdk__::typed::Encode for KbDeletePageResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbDeletePageResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbDeletePageResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbDeletePageResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbDeletePageResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbDeletePageResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbDeletePageResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbDeletePageResponse } }
pub static S__KbDeletePageResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__171, &P__175);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbDeletePageResponse_Map {
}
impl sdk__::typed::Encode for KbDeletePageResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbDeletePageResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbDeletePageResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbDeletePageResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbDeletePageResponse_Map } }
static S__KbDeletePageResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__176);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbDeletePageResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbDeletePageResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbDeletePageResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbDeletePageResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbDeletePageResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbDeletePageResponse_MapFailure } }
static S__KbDeletePageResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__177);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbDropBlockRequest {
    pub dir: KbDropBlockRequest_Dir,
    pub page: Id,
    pub space: Space,
    pub src: Id,
    pub target: Id,
}
impl sdk__::typed::Encode for KbDropBlockRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 5usize); sdk__::cbor::write_text(s__, "dir"); sdk__::typed::Encode::encode(&self.dir, s__); sdk__::cbor::write_text(s__, "src"); sdk__::typed::Encode::encode(&self.src, s__); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "target"); sdk__::typed::Encode::encode(&self.target, s__);  } }
impl sdk__::typed::FromValid for KbDropBlockRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { dir: <KbDropBlockRequest_Dir as sdk__::typed::FromValid>::from_valid(v__.get("dir")?)?, page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, src: <Id as sdk__::typed::FromValid>::from_valid(v__.get("src")?)?, target: <Id as sdk__::typed::FromValid>::from_valid(v__.get("target")?)?, }) } }
impl sdk__::wipe::Wipe for KbDropBlockRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.dir); sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.src); sdk__::wipe::Wipe::wipe(&mut self.target); } }
impl sdk__::typed::Typed for KbDropBlockRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbDropBlockRequest } }
pub static S__KbDropBlockRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__178);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbDropBlockRequest_Dir {
    Top,
    Left,
    Right,
    Bottom,
}
impl sdk__::typed::Encode for KbDropBlockRequest_Dir { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Top => { sdk__::cbor::write_text(s__, "top"); } Self::Left => { sdk__::cbor::write_text(s__, "left"); } Self::Right => { sdk__::cbor::write_text(s__, "right"); } Self::Bottom => { sdk__::cbor::write_text(s__, "bottom"); } } } }
impl sdk__::typed::FromValid for KbDropBlockRequest_Dir { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbDropBlockRequest_Dir, v__)? { 0 => ::core::option::Option::Some(Self::Top), 1 => ::core::option::Option::Some(Self::Left), 2 => ::core::option::Option::Some(Self::Right), 3 => ::core::option::Option::Some(Self::Bottom), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbDropBlockRequest_Dir { fn wipe(&mut self) { match self { Self::Top => {} Self::Left => {} Self::Right => {} Self::Bottom => {} }} }
impl sdk__::typed::Typed for KbDropBlockRequest_Dir { fn schema() -> &'static sdk__::schema::Node { &S__KbDropBlockRequest_Dir } }
static S__KbDropBlockRequest_Dir: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__183, &P__189);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbDropBlockResponse {
    Map(KbDropBlockResponse_Map),
    MapFailure(KbDropBlockResponse_MapFailure),
}
impl sdk__::typed::Encode for KbDropBlockResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbDropBlockResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbDropBlockResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbDropBlockResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbDropBlockResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbDropBlockResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbDropBlockResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbDropBlockResponse } }
pub static S__KbDropBlockResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__190, &P__194);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbDropBlockResponse_Map {
    pub focus: ::core::option::Option<KbFocus>,
}
impl sdk__::typed::Encode for KbDropBlockResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize + usize::from(self.focus.is_some())); if let ::core::option::Option::Some(x1__) = &self.focus { sdk__::cbor::write_text(s__, "focus"); sdk__::typed::Encode::encode(x1__, s__); }  } }
impl sdk__::typed::FromValid for KbDropBlockResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { focus: match v__.get("focus") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<KbFocus as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for KbDropBlockResponse_Map { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.focus { sdk__::wipe::Wipe::wipe(x1__); } self.focus = ::core::option::Option::None; } }
impl sdk__::typed::Typed for KbDropBlockResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbDropBlockResponse_Map } }
static S__KbDropBlockResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__195);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbDropBlockResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbDropBlockResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbDropBlockResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbDropBlockResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbDropBlockResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbDropBlockResponse_MapFailure } }
static S__KbDropBlockResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__196);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbDropToEndRequest {
    pub page: Id,
    pub space: Space,
    pub src: Id,
}
impl sdk__::typed::Encode for KbDropToEndRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "src"); sdk__::typed::Encode::encode(&self.src, s__); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbDropToEndRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, src: <Id as sdk__::typed::FromValid>::from_valid(v__.get("src")?)?, }) } }
impl sdk__::wipe::Wipe for KbDropToEndRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.src); } }
impl sdk__::typed::Typed for KbDropToEndRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbDropToEndRequest } }
pub static S__KbDropToEndRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__197);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbDropToEndResponse {
    Map(KbDropToEndResponse_Map),
    MapFailure(KbDropToEndResponse_MapFailure),
}
impl sdk__::typed::Encode for KbDropToEndResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbDropToEndResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbDropToEndResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbDropToEndResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbDropToEndResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbDropToEndResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbDropToEndResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbDropToEndResponse } }
pub static S__KbDropToEndResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__198, &P__202);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbDropToEndResponse_Map {
}
impl sdk__::typed::Encode for KbDropToEndResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbDropToEndResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbDropToEndResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbDropToEndResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbDropToEndResponse_Map } }
static S__KbDropToEndResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__203);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbDropToEndResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbDropToEndResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbDropToEndResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbDropToEndResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbDropToEndResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbDropToEndResponse_MapFailure } }
static S__KbDropToEndResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__204);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbEditRequest {
    pub block: Id,
    pub inserted: sdk__::typed::BoundedText<0, 1048576>,
    pub pos: u32,
    pub removed: u32,
    pub space: Space,
}
impl sdk__::typed::Encode for KbEditRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 5usize); sdk__::cbor::write_text(s__, "pos"); sdk__::cbor::write_uint(s__, u64::from(*(&self.pos))); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "removed"); sdk__::cbor::write_uint(s__, u64::from(*(&self.removed))); sdk__::cbor::write_text(s__, "inserted"); sdk__::cbor::write_text(s__, (&self.inserted).as_str());  } }
impl sdk__::typed::FromValid for KbEditRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, inserted: <sdk__::typed::BoundedText<0, 1048576>>::new((v__.get("inserted")?).as_str()?).ok()?, pos: <u32>::try_from((v__.get("pos")?).as_u64()?).ok()?, removed: <u32>::try_from((v__.get("removed")?).as_u64()?).ok()?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbEditRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.inserted); sdk__::wipe::Wipe::wipe(&mut self.pos); sdk__::wipe::Wipe::wipe(&mut self.removed); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbEditRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbEditRequest } }
pub static S__KbEditRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__206);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbEditResponse {
    Map(KbEditResponse_Map),
    MapFailure(KbEditResponse_MapFailure),
}
impl sdk__::typed::Encode for KbEditResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbEditResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbEditResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbEditResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbEditResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbEditResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbEditResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbEditResponse } }
pub static S__KbEditResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__207, &P__211);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbEditResponse_Map {
}
impl sdk__::typed::Encode for KbEditResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbEditResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbEditResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbEditResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbEditResponse_Map } }
static S__KbEditResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__212);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbEditResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbEditResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbEditResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbEditResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbEditResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbEditResponse_MapFailure } }
static S__KbEditResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__213);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbEmbed {
    MapIndexKindPayload(KbEmbed_MapIndexKindPayload),
    Page(KbEmbed_Page),
    Table(KbEmbed_Table),
}
impl sdk__::typed::Encode for KbEmbed { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapIndexKindPayload(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::Page(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::Table(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbEmbed { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbEmbed, v__)? { 0 => ::core::option::Option::Some(Self::MapIndexKindPayload(<KbEmbed_MapIndexKindPayload as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::Page(<KbEmbed_Page as sdk__::typed::FromValid>::from_valid(v__)?)), 2 => ::core::option::Option::Some(Self::Table(<KbEmbed_Table as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbEmbed { fn wipe(&mut self) { match self { Self::MapIndexKindPayload(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::Page(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::Table(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbEmbed { fn schema() -> &'static sdk__::schema::Node { &S__KbEmbed } }
pub static S__KbEmbed: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__214, &P__221);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbEmbed_MapIndexKindPayload {
    pub index: u32,
    pub kind: KbEmbed_MapIndexKindPayload_Kind,
    pub payload: Id,
}
impl sdk__::typed::Encode for KbEmbed_MapIndexKindPayload { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "kind"); sdk__::typed::Encode::encode(&self.kind, s__); sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index))); sdk__::cbor::write_text(s__, "payload"); sdk__::typed::Encode::encode(&self.payload, s__);  } }
impl sdk__::typed::FromValid for KbEmbed_MapIndexKindPayload { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, kind: <KbEmbed_MapIndexKindPayload_Kind as sdk__::typed::FromValid>::from_valid(v__.get("kind")?)?, payload: <Id as sdk__::typed::FromValid>::from_valid(v__.get("payload")?)?, }) } }
impl sdk__::wipe::Wipe for KbEmbed_MapIndexKindPayload { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.index); sdk__::wipe::Wipe::wipe(&mut self.kind); sdk__::wipe::Wipe::wipe(&mut self.payload); } }
impl sdk__::typed::Typed for KbEmbed_MapIndexKindPayload { fn schema() -> &'static sdk__::schema::Node { &S__KbEmbed_MapIndexKindPayload } }
static S__KbEmbed_MapIndexKindPayload: sdk__::schema::Node = sdk__::schema::Node::Map(&F__222);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbEmbed_MapIndexKindPayload_Kind {
    Chip,
    Image,
    Pending,
}
impl sdk__::typed::Encode for KbEmbed_MapIndexKindPayload_Kind { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Chip => { sdk__::cbor::write_text(s__, "chip"); } Self::Image => { sdk__::cbor::write_text(s__, "image"); } Self::Pending => { sdk__::cbor::write_text(s__, "pending"); } } } }
impl sdk__::typed::FromValid for KbEmbed_MapIndexKindPayload_Kind { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbEmbed_MapIndexKindPayload_Kind, v__)? { 0 => ::core::option::Option::Some(Self::Chip), 1 => ::core::option::Option::Some(Self::Image), 2 => ::core::option::Option::Some(Self::Pending), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbEmbed_MapIndexKindPayload_Kind { fn wipe(&mut self) { match self { Self::Chip => {} Self::Image => {} Self::Pending => {} }} }
impl sdk__::typed::Typed for KbEmbed_MapIndexKindPayload_Kind { fn schema() -> &'static sdk__::schema::Node { &S__KbEmbed_MapIndexKindPayload_Kind } }
static S__KbEmbed_MapIndexKindPayload_Kind: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__226, &P__231);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbEmbed_Page {
    pub index: u32,
    pub payload: Id,
    pub title: ::std::string::String,
}
impl sdk__::typed::Encode for KbEmbed_Page { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "kind"); sdk__::cbor::write_text(s__, "page"); sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index))); sdk__::cbor::write_text(s__, "title"); sdk__::cbor::write_text(s__, &self.title); sdk__::cbor::write_text(s__, "payload"); sdk__::typed::Encode::encode(&self.payload, s__);  } }
impl sdk__::typed::FromValid for KbEmbed_Page { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, payload: <Id as sdk__::typed::FromValid>::from_valid(v__.get("payload")?)?, title: ::std::string::String::from((v__.get("title")?).as_str()?), }) } }
impl sdk__::wipe::Wipe for KbEmbed_Page { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.index); sdk__::wipe::Wipe::wipe(&mut self.payload); sdk__::wipe::Wipe::wipe(&mut self.title); } }
impl sdk__::typed::Typed for KbEmbed_Page { fn schema() -> &'static sdk__::schema::Node { &S__KbEmbed_Page } }
static S__KbEmbed_Page: sdk__::schema::Node = sdk__::schema::Node::Map(&F__233);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbEmbed_Table {
    pub index: u32,
    pub payload: Id,
    pub rows: ::std::vec::Vec<::std::vec::Vec<KbCell>>,
}
impl sdk__::typed::Encode for KbEmbed_Table { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "kind"); sdk__::cbor::write_text(s__, "table"); sdk__::cbor::write_text(s__, "rows"); { let l1__ = &self.rows; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { { let l2__ = x1__; sdk__::cbor::write_array_head(s__, l2__.len()); for x2__ in l2__.iter() { sdk__::typed::Encode::encode(x2__, s__); } } } } sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index))); sdk__::cbor::write_text(s__, "payload"); sdk__::typed::Encode::encode(&self.payload, s__);  } }
impl sdk__::typed::FromValid for KbEmbed_Table { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, payload: <Id as sdk__::typed::FromValid>::from_valid(v__.get("payload")?)?, rows: { let xs1__ = (v__.get("rows")?).as_array()?; let mut o1__: ::std::vec::Vec<::std::vec::Vec<KbCell>> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push({ let xs2__ = (x1__).as_array()?; let mut o2__: ::std::vec::Vec<KbCell> = ::std::vec::Vec::with_capacity(xs2__.len()); for x2__ in xs2__ { o2__.push(<KbCell as sdk__::typed::FromValid>::from_valid(x2__)?); } o2__ }); } o1__ }, }) } }
impl sdk__::wipe::Wipe for KbEmbed_Table { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.index); sdk__::wipe::Wipe::wipe(&mut self.payload); { let l1__ = &mut self.rows; for x1__ in l1__.iter_mut() { { let l2__ = x1__; for x2__ in l2__.iter_mut() { sdk__::wipe::Wipe::wipe(x2__); } sdk__::typed::wipe_storage(l2__); } } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for KbEmbed_Table { fn schema() -> &'static sdk__::schema::Node { &S__KbEmbed_Table } }
static S__KbEmbed_Table: sdk__::schema::Node = sdk__::schema::Node::Map(&F__237);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbFocus {
    pub block: Id,
    pub caret: u32,
}
impl sdk__::typed::Encode for KbFocus { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "caret"); sdk__::cbor::write_uint(s__, u64::from(*(&self.caret)));  } }
impl sdk__::typed::FromValid for KbFocus { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, caret: <u32>::try_from((v__.get("caret")?).as_u64()?).ok()?, }) } }
impl sdk__::wipe::Wipe for KbFocus { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.caret); } }
impl sdk__::typed::Typed for KbFocus { fn schema() -> &'static sdk__::schema::Node { &S__KbFocus } }
pub static S__KbFocus: sdk__::schema::Node = sdk__::schema::Node::Map(&F__238);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbFragment {
    pub end: u32,
    pub obj: Id,
    pub quote: ::std::string::String,
    pub start: u32,
}
impl sdk__::typed::Encode for KbFragment { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "end"); sdk__::cbor::write_uint(s__, u64::from(*(&self.end))); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "quote"); sdk__::cbor::write_text(s__, &self.quote); sdk__::cbor::write_text(s__, "start"); sdk__::cbor::write_uint(s__, u64::from(*(&self.start)));  } }
impl sdk__::typed::FromValid for KbFragment { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { end: <u32>::try_from((v__.get("end")?).as_u64()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, quote: ::std::string::String::from((v__.get("quote")?).as_str()?), start: <u32>::try_from((v__.get("start")?).as_u64()?).ok()?, }) } }
impl sdk__::wipe::Wipe for KbFragment { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.end); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.quote); sdk__::wipe::Wipe::wipe(&mut self.start); } }
impl sdk__::typed::Typed for KbFragment { fn schema() -> &'static sdk__::schema::Node { &S__KbFragment } }
pub static S__KbFragment: sdk__::schema::Node = sdk__::schema::Node::Map(&F__239);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbInsertBlockRequest {
    pub act: sdk__::typed::BoundedText<0, 32>,
    pub after: ::core::option::Option<Id>,
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbInsertBlockRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize + usize::from(self.after.is_some())); sdk__::cbor::write_text(s__, "act"); sdk__::cbor::write_text(s__, (&self.act).as_str()); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); if let ::core::option::Option::Some(x1__) = &self.after { sdk__::cbor::write_text(s__, "after"); sdk__::typed::Encode::encode(x1__, s__); } sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbInsertBlockRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { act: <sdk__::typed::BoundedText<0, 32>>::new((v__.get("act")?).as_str()?).ok()?, after: match v__.get("after") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Id as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbInsertBlockRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.act); if let ::core::option::Option::Some(x1__) = &mut self.after { sdk__::wipe::Wipe::wipe(x1__); } self.after = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbInsertBlockRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertBlockRequest } }
pub static S__KbInsertBlockRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__241);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbInsertBlockResponse {
    MapFocus(KbInsertBlockResponse_MapFocus),
    MapFailure(KbInsertBlockResponse_MapFailure),
}
impl sdk__::typed::Encode for KbInsertBlockResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFocus(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbInsertBlockResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbInsertBlockResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFocus(<KbInsertBlockResponse_MapFocus as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbInsertBlockResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbInsertBlockResponse { fn wipe(&mut self) { match self { Self::MapFocus(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbInsertBlockResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertBlockResponse } }
pub static S__KbInsertBlockResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__242, &P__246);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbInsertBlockResponse_MapFocus {
    pub focus: KbFocus,
}
impl sdk__::typed::Encode for KbInsertBlockResponse_MapFocus { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "focus"); sdk__::typed::Encode::encode(&self.focus, s__);  } }
impl sdk__::typed::FromValid for KbInsertBlockResponse_MapFocus { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { focus: <KbFocus as sdk__::typed::FromValid>::from_valid(v__.get("focus")?)?, }) } }
impl sdk__::wipe::Wipe for KbInsertBlockResponse_MapFocus { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.focus); } }
impl sdk__::typed::Typed for KbInsertBlockResponse_MapFocus { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertBlockResponse_MapFocus } }
static S__KbInsertBlockResponse_MapFocus: sdk__::schema::Node = sdk__::schema::Node::Map(&F__247);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbInsertBlockResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbInsertBlockResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbInsertBlockResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbInsertBlockResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbInsertBlockResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertBlockResponse_MapFailure } }
static S__KbInsertBlockResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__248);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbInsertImageRequest {
    pub block: Id,
    pub bytes: sdk__::typed::BoundedBytes<1, 16777216>,
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbInsertImageRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "bytes"); sdk__::cbor::write_bytes(s__, (&self.bytes).as_bytes()); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbInsertImageRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, bytes: <sdk__::typed::BoundedBytes<1, 16777216>>::new((v__.get("bytes")?).as_bytes()?).ok()?, page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbInsertImageRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.bytes); sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbInsertImageRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertImageRequest } }
pub static S__KbInsertImageRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__250);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbInsertImageResponse {
    MapFailure(KbInsertImageResponse_MapFailure),
    MapArtifact(KbInsertImageResponse_MapArtifact),
}
impl sdk__::typed::Encode for KbInsertImageResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapArtifact(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbInsertImageResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbInsertImageResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<KbInsertImageResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapArtifact(<KbInsertImageResponse_MapArtifact as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbInsertImageResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapArtifact(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbInsertImageResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertImageResponse } }
pub static S__KbInsertImageResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__251, &P__255);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbInsertImageResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbInsertImageResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbInsertImageResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbInsertImageResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbInsertImageResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertImageResponse_MapFailure } }
static S__KbInsertImageResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__256);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbInsertImageResponse_MapArtifact {
    pub artifact: Id,
}
impl sdk__::typed::Encode for KbInsertImageResponse_MapArtifact { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "artifact"); sdk__::typed::Encode::encode(&self.artifact, s__);  } }
impl sdk__::typed::FromValid for KbInsertImageResponse_MapArtifact { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { artifact: <Id as sdk__::typed::FromValid>::from_valid(v__.get("artifact")?)?, }) } }
impl sdk__::wipe::Wipe for KbInsertImageResponse_MapArtifact { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.artifact); } }
impl sdk__::typed::Typed for KbInsertImageResponse_MapArtifact { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertImageResponse_MapArtifact } }
static S__KbInsertImageResponse_MapArtifact: sdk__::schema::Node = sdk__::schema::Node::Map(&F__257);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbInsertPageLinkRequest {
    pub block: Id,
    pub pos: u32,
    pub space: Space,
    pub target: Id,
}
impl sdk__::typed::Encode for KbInsertPageLinkRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "pos"); sdk__::cbor::write_uint(s__, u64::from(*(&self.pos))); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "target"); sdk__::typed::Encode::encode(&self.target, s__);  } }
impl sdk__::typed::FromValid for KbInsertPageLinkRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, pos: <u32>::try_from((v__.get("pos")?).as_u64()?).ok()?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, target: <Id as sdk__::typed::FromValid>::from_valid(v__.get("target")?)?, }) } }
impl sdk__::wipe::Wipe for KbInsertPageLinkRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.pos); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.target); } }
impl sdk__::typed::Typed for KbInsertPageLinkRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertPageLinkRequest } }
pub static S__KbInsertPageLinkRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__258);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbInsertPageLinkResponse {
    Map(KbInsertPageLinkResponse_Map),
    MapFailure(KbInsertPageLinkResponse_MapFailure),
}
impl sdk__::typed::Encode for KbInsertPageLinkResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbInsertPageLinkResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbInsertPageLinkResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbInsertPageLinkResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbInsertPageLinkResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbInsertPageLinkResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbInsertPageLinkResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertPageLinkResponse } }
pub static S__KbInsertPageLinkResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__259, &P__263);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbInsertPageLinkResponse_Map {
}
impl sdk__::typed::Encode for KbInsertPageLinkResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbInsertPageLinkResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbInsertPageLinkResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbInsertPageLinkResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertPageLinkResponse_Map } }
static S__KbInsertPageLinkResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__264);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbInsertPageLinkResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbInsertPageLinkResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbInsertPageLinkResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbInsertPageLinkResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbInsertPageLinkResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertPageLinkResponse_MapFailure } }
static S__KbInsertPageLinkResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__265);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbInsertTableRequest {
    pub block: Id,
    pub pos: u32,
    pub space: Space,
}
impl sdk__::typed::Encode for KbInsertTableRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "pos"); sdk__::cbor::write_uint(s__, u64::from(*(&self.pos))); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbInsertTableRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, pos: <u32>::try_from((v__.get("pos")?).as_u64()?).ok()?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbInsertTableRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.pos); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbInsertTableRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertTableRequest } }
pub static S__KbInsertTableRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__266);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbInsertTableResponse {
    Map(KbInsertTableResponse_Map),
    MapFailure(KbInsertTableResponse_MapFailure),
}
impl sdk__::typed::Encode for KbInsertTableResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbInsertTableResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbInsertTableResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbInsertTableResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbInsertTableResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbInsertTableResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbInsertTableResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertTableResponse } }
pub static S__KbInsertTableResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__267, &P__271);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbInsertTableResponse_Map {
}
impl sdk__::typed::Encode for KbInsertTableResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbInsertTableResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbInsertTableResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbInsertTableResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertTableResponse_Map } }
static S__KbInsertTableResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__272);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbInsertTableResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbInsertTableResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbInsertTableResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbInsertTableResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbInsertTableResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbInsertTableResponse_MapFailure } }
static S__KbInsertTableResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__273);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbJoinBlockRequest {
    pub block: Id,
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbJoinBlockRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbJoinBlockRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbJoinBlockRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbJoinBlockRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbJoinBlockRequest } }
pub static S__KbJoinBlockRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__274);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbJoinBlockResponse {
    Map(KbJoinBlockResponse_Map),
    MapFailure(KbJoinBlockResponse_MapFailure),
}
impl sdk__::typed::Encode for KbJoinBlockResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbJoinBlockResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbJoinBlockResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbJoinBlockResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbJoinBlockResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbJoinBlockResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbJoinBlockResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbJoinBlockResponse } }
pub static S__KbJoinBlockResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__275, &P__279);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbJoinBlockResponse_Map {
    pub focus: ::core::option::Option<KbFocus>,
}
impl sdk__::typed::Encode for KbJoinBlockResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize + usize::from(self.focus.is_some())); if let ::core::option::Option::Some(x1__) = &self.focus { sdk__::cbor::write_text(s__, "focus"); sdk__::typed::Encode::encode(x1__, s__); }  } }
impl sdk__::typed::FromValid for KbJoinBlockResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { focus: match v__.get("focus") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<KbFocus as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for KbJoinBlockResponse_Map { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.focus { sdk__::wipe::Wipe::wipe(x1__); } self.focus = ::core::option::Option::None; } }
impl sdk__::typed::Typed for KbJoinBlockResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbJoinBlockResponse_Map } }
static S__KbJoinBlockResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__280);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbJoinBlockResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbJoinBlockResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbJoinBlockResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbJoinBlockResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbJoinBlockResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbJoinBlockResponse_MapFailure } }
static S__KbJoinBlockResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__281);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbLeaf {
    pub block: KbBlock,
    pub embeds: ::std::vec::Vec<KbEmbed>,
    pub kind: ::std::string::String,
    pub number: u32,
    pub spans: ::std::vec::Vec<Span>,
    pub text: ::std::string::String,
}
impl sdk__::typed::Encode for KbLeaf { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 6usize); sdk__::cbor::write_text(s__, "kind"); sdk__::cbor::write_text(s__, &self.kind); sdk__::cbor::write_text(s__, "text"); sdk__::cbor::write_text(s__, &self.text); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "spans"); { let l1__ = &self.spans; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } } sdk__::cbor::write_text(s__, "embeds"); { let l1__ = &self.embeds; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } } sdk__::cbor::write_text(s__, "number"); sdk__::cbor::write_uint(s__, u64::from(*(&self.number)));  } }
impl sdk__::typed::FromValid for KbLeaf { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <KbBlock as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, embeds: { let xs1__ = (v__.get("embeds")?).as_array()?; let mut o1__: ::std::vec::Vec<KbEmbed> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<KbEmbed as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, kind: ::std::string::String::from((v__.get("kind")?).as_str()?), number: <u32>::try_from((v__.get("number")?).as_u64()?).ok()?, spans: { let xs1__ = (v__.get("spans")?).as_array()?; let mut o1__: ::std::vec::Vec<Span> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<Span as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, text: ::std::string::String::from((v__.get("text")?).as_str()?), }) } }
impl sdk__::wipe::Wipe for KbLeaf { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); { let l1__ = &mut self.embeds; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } sdk__::wipe::Wipe::wipe(&mut self.kind); sdk__::wipe::Wipe::wipe(&mut self.number); { let l1__ = &mut self.spans; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } sdk__::wipe::Wipe::wipe(&mut self.text); } }
impl sdk__::typed::Typed for KbLeaf { fn schema() -> &'static sdk__::schema::Node { &S__KbLeaf } }
pub static S__KbLeaf: sdk__::schema::Node = sdk__::schema::Node::Map(&F__284);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMakeHeadingRequest {
    pub block: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbMakeHeadingRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbMakeHeadingRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbMakeHeadingRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbMakeHeadingRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbMakeHeadingRequest } }
pub static S__KbMakeHeadingRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__285);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbMakeHeadingResponse {
    Map(KbMakeHeadingResponse_Map),
    MapFailure(KbMakeHeadingResponse_MapFailure),
}
impl sdk__::typed::Encode for KbMakeHeadingResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbMakeHeadingResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbMakeHeadingResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbMakeHeadingResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbMakeHeadingResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbMakeHeadingResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbMakeHeadingResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbMakeHeadingResponse } }
pub static S__KbMakeHeadingResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__286, &P__290);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMakeHeadingResponse_Map {
}
impl sdk__::typed::Encode for KbMakeHeadingResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbMakeHeadingResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbMakeHeadingResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbMakeHeadingResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbMakeHeadingResponse_Map } }
static S__KbMakeHeadingResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__291);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMakeHeadingResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbMakeHeadingResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbMakeHeadingResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbMakeHeadingResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbMakeHeadingResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbMakeHeadingResponse_MapFailure } }
static S__KbMakeHeadingResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__292);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMakeRegionRequest {
    pub block: Id,
    pub kind: KbMakeRegionRequest_Kind,
    pub space: Space,
}
impl sdk__::typed::Encode for KbMakeRegionRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "kind"); sdk__::typed::Encode::encode(&self.kind, s__); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbMakeRegionRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, kind: <KbMakeRegionRequest_Kind as sdk__::typed::FromValid>::from_valid(v__.get("kind")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbMakeRegionRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.kind); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbMakeRegionRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbMakeRegionRequest } }
pub static S__KbMakeRegionRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__293);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbMakeRegionRequest_Kind {
    Eqblock,
    Codeblock,
}
impl sdk__::typed::Encode for KbMakeRegionRequest_Kind { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Eqblock => { sdk__::cbor::write_text(s__, "eqblock"); } Self::Codeblock => { sdk__::cbor::write_text(s__, "codeblock"); } } } }
impl sdk__::typed::FromValid for KbMakeRegionRequest_Kind { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbMakeRegionRequest_Kind, v__)? { 0 => ::core::option::Option::Some(Self::Eqblock), 1 => ::core::option::Option::Some(Self::Codeblock), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbMakeRegionRequest_Kind { fn wipe(&mut self) { match self { Self::Eqblock => {} Self::Codeblock => {} }} }
impl sdk__::typed::Typed for KbMakeRegionRequest_Kind { fn schema() -> &'static sdk__::schema::Node { &S__KbMakeRegionRequest_Kind } }
static S__KbMakeRegionRequest_Kind: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__296, &P__300);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbMakeRegionResponse {
    Map(KbMakeRegionResponse_Map),
    MapFailure(KbMakeRegionResponse_MapFailure),
}
impl sdk__::typed::Encode for KbMakeRegionResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbMakeRegionResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbMakeRegionResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbMakeRegionResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbMakeRegionResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbMakeRegionResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbMakeRegionResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbMakeRegionResponse } }
pub static S__KbMakeRegionResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__301, &P__305);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMakeRegionResponse_Map {
}
impl sdk__::typed::Encode for KbMakeRegionResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbMakeRegionResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbMakeRegionResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbMakeRegionResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbMakeRegionResponse_Map } }
static S__KbMakeRegionResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__306);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMakeRegionResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbMakeRegionResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbMakeRegionResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbMakeRegionResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbMakeRegionResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbMakeRegionResponse_MapFailure } }
static S__KbMakeRegionResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__307);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMarkRequest {
    pub block: Id,
    pub end: u32,
    pub kind: sdk__::typed::BoundedText<1, 1024>,
    pub space: Space,
    pub start: u32,
    pub value: sdk__::typed::BoundedText<0, 65536>,
}
impl sdk__::typed::Encode for KbMarkRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 6usize); sdk__::cbor::write_text(s__, "end"); sdk__::cbor::write_uint(s__, u64::from(*(&self.end))); sdk__::cbor::write_text(s__, "kind"); sdk__::cbor::write_text(s__, (&self.kind).as_str()); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "start"); sdk__::cbor::write_uint(s__, u64::from(*(&self.start))); sdk__::cbor::write_text(s__, "value"); sdk__::cbor::write_text(s__, (&self.value).as_str());  } }
impl sdk__::typed::FromValid for KbMarkRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, end: <u32>::try_from((v__.get("end")?).as_u64()?).ok()?, kind: <sdk__::typed::BoundedText<1, 1024>>::new((v__.get("kind")?).as_str()?).ok()?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, start: <u32>::try_from((v__.get("start")?).as_u64()?).ok()?, value: <sdk__::typed::BoundedText<0, 65536>>::new((v__.get("value")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for KbMarkRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.end); sdk__::wipe::Wipe::wipe(&mut self.kind); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.start); sdk__::wipe::Wipe::wipe(&mut self.value); } }
impl sdk__::typed::Typed for KbMarkRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbMarkRequest } }
pub static S__KbMarkRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__310);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbMarkResponse {
    Map(KbMarkResponse_Map),
    MapFailure(KbMarkResponse_MapFailure),
}
impl sdk__::typed::Encode for KbMarkResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbMarkResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbMarkResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbMarkResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbMarkResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbMarkResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbMarkResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbMarkResponse } }
pub static S__KbMarkResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__311, &P__315);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMarkResponse_Map {
}
impl sdk__::typed::Encode for KbMarkResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbMarkResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbMarkResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbMarkResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbMarkResponse_Map } }
static S__KbMarkResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__316);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMarkResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbMarkResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbMarkResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbMarkResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbMarkResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbMarkResponse_MapFailure } }
static S__KbMarkResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__317);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMessage {
    pub author: ::std::string::String,
    pub text: ::std::string::String,
}
impl sdk__::typed::Encode for KbMessage { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "text"); sdk__::cbor::write_text(s__, &self.text); sdk__::cbor::write_text(s__, "author"); sdk__::cbor::write_text(s__, &self.author);  } }
impl sdk__::typed::FromValid for KbMessage { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { author: ::std::string::String::from((v__.get("author")?).as_str()?), text: ::std::string::String::from((v__.get("text")?).as_str()?), }) } }
impl sdk__::wipe::Wipe for KbMessage { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.author); sdk__::wipe::Wipe::wipe(&mut self.text); } }
impl sdk__::typed::Typed for KbMessage { fn schema() -> &'static sdk__::schema::Node { &S__KbMessage } }
pub static S__KbMessage: sdk__::schema::Node = sdk__::schema::Node::Map(&F__318);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMoveBlockRequest {
    pub block: Id,
    pub delta: i32,
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbMoveBlockRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "delta"); sdk__::cbor::write_int(s__, i64::from(*(&self.delta))); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbMoveBlockRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, delta: <i32>::try_from((v__.get("delta")?).as_i64()?).ok()?, page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbMoveBlockRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.delta); sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbMoveBlockRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbMoveBlockRequest } }
pub static S__KbMoveBlockRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__319);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbMoveBlockResponse {
    Map(KbMoveBlockResponse_Map),
    MapFailure(KbMoveBlockResponse_MapFailure),
}
impl sdk__::typed::Encode for KbMoveBlockResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbMoveBlockResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbMoveBlockResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbMoveBlockResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbMoveBlockResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbMoveBlockResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbMoveBlockResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbMoveBlockResponse } }
pub static S__KbMoveBlockResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__320, &P__324);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMoveBlockResponse_Map {
    pub focus: ::core::option::Option<KbFocus>,
}
impl sdk__::typed::Encode for KbMoveBlockResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize + usize::from(self.focus.is_some())); if let ::core::option::Option::Some(x1__) = &self.focus { sdk__::cbor::write_text(s__, "focus"); sdk__::typed::Encode::encode(x1__, s__); }  } }
impl sdk__::typed::FromValid for KbMoveBlockResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { focus: match v__.get("focus") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<KbFocus as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for KbMoveBlockResponse_Map { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.focus { sdk__::wipe::Wipe::wipe(x1__); } self.focus = ::core::option::Option::None; } }
impl sdk__::typed::Typed for KbMoveBlockResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbMoveBlockResponse_Map } }
static S__KbMoveBlockResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__325);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMoveBlockResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbMoveBlockResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbMoveBlockResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbMoveBlockResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbMoveBlockResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbMoveBlockResponse_MapFailure } }
static S__KbMoveBlockResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__326);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMovePageRequest {
    pub page: Id,
    pub space: Space,
    pub target: Id,
    pub zone: KbMovePageRequest_Zone,
}
impl sdk__::typed::Encode for KbMovePageRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "zone"); sdk__::typed::Encode::encode(&self.zone, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "target"); sdk__::typed::Encode::encode(&self.target, s__);  } }
impl sdk__::typed::FromValid for KbMovePageRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, target: <Id as sdk__::typed::FromValid>::from_valid(v__.get("target")?)?, zone: <KbMovePageRequest_Zone as sdk__::typed::FromValid>::from_valid(v__.get("zone")?)?, }) } }
impl sdk__::wipe::Wipe for KbMovePageRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.target); sdk__::wipe::Wipe::wipe(&mut self.zone); } }
impl sdk__::typed::Typed for KbMovePageRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbMovePageRequest } }
pub static S__KbMovePageRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__327);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbMovePageRequest_Zone {
    Into,
    Above,
    Below,
}
impl sdk__::typed::Encode for KbMovePageRequest_Zone { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Into => { sdk__::cbor::write_text(s__, "into"); } Self::Above => { sdk__::cbor::write_text(s__, "above"); } Self::Below => { sdk__::cbor::write_text(s__, "below"); } } } }
impl sdk__::typed::FromValid for KbMovePageRequest_Zone { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbMovePageRequest_Zone, v__)? { 0 => ::core::option::Option::Some(Self::Into), 1 => ::core::option::Option::Some(Self::Above), 2 => ::core::option::Option::Some(Self::Below), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbMovePageRequest_Zone { fn wipe(&mut self) { match self { Self::Into => {} Self::Above => {} Self::Below => {} }} }
impl sdk__::typed::Typed for KbMovePageRequest_Zone { fn schema() -> &'static sdk__::schema::Node { &S__KbMovePageRequest_Zone } }
static S__KbMovePageRequest_Zone: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__331, &P__336);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbMovePageResponse {
    Map(KbMovePageResponse_Map),
    MapFailure(KbMovePageResponse_MapFailure),
}
impl sdk__::typed::Encode for KbMovePageResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbMovePageResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbMovePageResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbMovePageResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbMovePageResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbMovePageResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbMovePageResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbMovePageResponse } }
pub static S__KbMovePageResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__337, &P__341);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMovePageResponse_Map {
}
impl sdk__::typed::Encode for KbMovePageResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbMovePageResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbMovePageResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbMovePageResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbMovePageResponse_Map } }
static S__KbMovePageResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__342);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbMovePageResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbMovePageResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbMovePageResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbMovePageResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbMovePageResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbMovePageResponse_MapFailure } }
static S__KbMovePageResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__343);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbNode {
    MapLeaf(KbNode_MapLeaf),
    MapChildrenContainer(KbNode_MapChildrenContainer),
}
impl sdk__::typed::Encode for KbNode { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapLeaf(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapChildrenContainer(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbNode { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbNode, v__)? { 0 => ::core::option::Option::Some(Self::MapLeaf(<KbNode_MapLeaf as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapChildrenContainer(<KbNode_MapChildrenContainer as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbNode { fn wipe(&mut self) { match self { Self::MapLeaf(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapChildrenContainer(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbNode { fn schema() -> &'static sdk__::schema::Node { &S__KbNode } }
pub static S__KbNode: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__344, &P__348);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbNode_MapLeaf {
    pub leaf: KbLeaf,
}
impl sdk__::typed::Encode for KbNode_MapLeaf { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "leaf"); sdk__::typed::Encode::encode(&self.leaf, s__);  } }
impl sdk__::typed::FromValid for KbNode_MapLeaf { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { leaf: <KbLeaf as sdk__::typed::FromValid>::from_valid(v__.get("leaf")?)?, }) } }
impl sdk__::wipe::Wipe for KbNode_MapLeaf { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.leaf); } }
impl sdk__::typed::Typed for KbNode_MapLeaf { fn schema() -> &'static sdk__::schema::Node { &S__KbNode_MapLeaf } }
static S__KbNode_MapLeaf: sdk__::schema::Node = sdk__::schema::Node::Map(&F__349);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbNode_MapChildrenContainer {
    pub children: ::std::vec::Vec<KbNode>,
    pub container: KbBlock,
}
impl sdk__::typed::Encode for KbNode_MapChildrenContainer { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "children"); { let l1__ = &self.children; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } } sdk__::cbor::write_text(s__, "container"); sdk__::typed::Encode::encode(&self.container, s__);  } }
impl sdk__::typed::FromValid for KbNode_MapChildrenContainer { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { children: { let xs1__ = (v__.get("children")?).as_array()?; let mut o1__: ::std::vec::Vec<KbNode> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<KbNode as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, container: <KbBlock as sdk__::typed::FromValid>::from_valid(v__.get("container")?)?, }) } }
impl sdk__::wipe::Wipe for KbNode_MapChildrenContainer { fn wipe(&mut self) { { let l1__ = &mut self.children; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } sdk__::wipe::Wipe::wipe(&mut self.container); } }
impl sdk__::typed::Typed for KbNode_MapChildrenContainer { fn schema() -> &'static sdk__::schema::Node { &S__KbNode_MapChildrenContainer } }
static S__KbNode_MapChildrenContainer: sdk__::schema::Node = sdk__::schema::Node::Map(&F__351);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbOpenPageRequest {
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbOpenPageRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbOpenPageRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbOpenPageRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbOpenPageRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbOpenPageRequest } }
pub static S__KbOpenPageRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__352);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbOpenPageResponse {
    Map(KbOpenPageResponse_Map),
    MapFailure(KbOpenPageResponse_MapFailure),
}
impl sdk__::typed::Encode for KbOpenPageResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbOpenPageResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbOpenPageResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbOpenPageResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbOpenPageResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbOpenPageResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbOpenPageResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbOpenPageResponse } }
pub static S__KbOpenPageResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__353, &P__357);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbOpenPageResponse_Map {
}
impl sdk__::typed::Encode for KbOpenPageResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbOpenPageResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbOpenPageResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbOpenPageResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbOpenPageResponse_Map } }
static S__KbOpenPageResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__358);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbOpenPageResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbOpenPageResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbOpenPageResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbOpenPageResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbOpenPageResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbOpenPageResponse_MapFailure } }
static S__KbOpenPageResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__359);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPage {
    pub atom: ::core::option::Option<Id>,
    pub conflicted: bool,
    pub depth: u32,
    pub list_obj: ::core::option::Option<Id>,
    pub obj: Id,
    pub origin: Id,
    pub orphan: bool,
    pub parent: ::core::option::Option<Id>,
    pub raw_idx: ::core::option::Option<u32>,
    pub title: ::std::string::String,
    pub title_conflict: ::std::vec::Vec<::std::string::String>,
}
impl sdk__::typed::Encode for KbPage { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 7usize + usize::from(self.atom.is_some()) + usize::from(self.list_obj.is_some()) + usize::from(self.parent.is_some()) + usize::from(self.raw_idx.is_some())); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); if let ::core::option::Option::Some(x1__) = &self.atom { sdk__::cbor::write_text(s__, "atom"); sdk__::typed::Encode::encode(x1__, s__); } sdk__::cbor::write_text(s__, "depth"); sdk__::cbor::write_uint(s__, u64::from(*(&self.depth))); sdk__::cbor::write_text(s__, "title"); sdk__::cbor::write_text(s__, &self.title); sdk__::cbor::write_text(s__, "origin"); sdk__::typed::Encode::encode(&self.origin, s__); sdk__::cbor::write_text(s__, "orphan"); sdk__::cbor::write_bool(s__, *(&self.orphan)); if let ::core::option::Option::Some(x1__) = &self.parent { sdk__::cbor::write_text(s__, "parent"); sdk__::typed::Encode::encode(x1__, s__); } if let ::core::option::Option::Some(x1__) = &self.raw_idx { sdk__::cbor::write_text(s__, "raw_idx"); sdk__::cbor::write_uint(s__, u64::from(*(x1__))); } if let ::core::option::Option::Some(x1__) = &self.list_obj { sdk__::cbor::write_text(s__, "list_obj"); sdk__::typed::Encode::encode(x1__, s__); } sdk__::cbor::write_text(s__, "conflicted"); sdk__::cbor::write_bool(s__, *(&self.conflicted)); sdk__::cbor::write_text(s__, "title_conflict"); { let l1__ = &self.title_conflict; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::cbor::write_text(s__, x1__); } }  } }
impl sdk__::typed::FromValid for KbPage { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { atom: match v__.get("atom") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Id as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, conflicted: (v__.get("conflicted")?).as_bool()?, depth: <u32>::try_from((v__.get("depth")?).as_u64()?).ok()?, list_obj: match v__.get("list_obj") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Id as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, origin: <Id as sdk__::typed::FromValid>::from_valid(v__.get("origin")?)?, orphan: (v__.get("orphan")?).as_bool()?, parent: match v__.get("parent") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Id as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, raw_idx: match v__.get("raw_idx") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<u32>::try_from((x1__).as_u64()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, title: ::std::string::String::from((v__.get("title")?).as_str()?), title_conflict: { let xs1__ = (v__.get("title_conflict")?).as_array()?; let mut o1__: ::std::vec::Vec<::std::string::String> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(::std::string::String::from((x1__).as_str()?)); } o1__ }, }) } }
impl sdk__::wipe::Wipe for KbPage { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.atom { sdk__::wipe::Wipe::wipe(x1__); } self.atom = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.conflicted); sdk__::wipe::Wipe::wipe(&mut self.depth); if let ::core::option::Option::Some(x1__) = &mut self.list_obj { sdk__::wipe::Wipe::wipe(x1__); } self.list_obj = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.origin); sdk__::wipe::Wipe::wipe(&mut self.orphan); if let ::core::option::Option::Some(x1__) = &mut self.parent { sdk__::wipe::Wipe::wipe(x1__); } self.parent = ::core::option::Option::None; if let ::core::option::Option::Some(x1__) = &mut self.raw_idx { sdk__::wipe::Wipe::wipe(x1__); } self.raw_idx = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.title); { let l1__ = &mut self.title_conflict; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for KbPage { fn schema() -> &'static sdk__::schema::Node { &S__KbPage } }
pub static S__KbPage: sdk__::schema::Node = sdk__::schema::Node::Map(&F__361);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPageBlocksRequest {
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbPageBlocksRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbPageBlocksRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbPageBlocksRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbPageBlocksRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbPageBlocksRequest } }
pub static S__KbPageBlocksRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__362);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbPageBlocksResponse {
    MapPage(KbPageBlocksResponse_MapPage),
    MapFailure(KbPageBlocksResponse_MapFailure),
}
impl sdk__::typed::Encode for KbPageBlocksResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapPage(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbPageBlocksResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbPageBlocksResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapPage(<KbPageBlocksResponse_MapPage as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbPageBlocksResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbPageBlocksResponse { fn wipe(&mut self) { match self { Self::MapPage(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbPageBlocksResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbPageBlocksResponse } }
pub static S__KbPageBlocksResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__363, &P__367);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPageBlocksResponse_MapPage {
    pub page: KbPageRender,
}
impl sdk__::typed::Encode for KbPageBlocksResponse_MapPage { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__);  } }
impl sdk__::typed::FromValid for KbPageBlocksResponse_MapPage { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { page: <KbPageRender as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, }) } }
impl sdk__::wipe::Wipe for KbPageBlocksResponse_MapPage { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.page); } }
impl sdk__::typed::Typed for KbPageBlocksResponse_MapPage { fn schema() -> &'static sdk__::schema::Node { &S__KbPageBlocksResponse_MapPage } }
static S__KbPageBlocksResponse_MapPage: sdk__::schema::Node = sdk__::schema::Node::Map(&F__368);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPageBlocksResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbPageBlocksResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbPageBlocksResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbPageBlocksResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbPageBlocksResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbPageBlocksResponse_MapFailure } }
static S__KbPageBlocksResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__369);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPageDagRequest {
    pub max_nodes: ::core::option::Option<u32>,
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbPageDagRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize + usize::from(self.max_nodes.is_some())); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); if let ::core::option::Option::Some(x1__) = &self.max_nodes { sdk__::cbor::write_text(s__, "max_nodes"); sdk__::cbor::write_uint(s__, u64::from(*(x1__))); }  } }
impl sdk__::typed::FromValid for KbPageDagRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { max_nodes: match v__.get("max_nodes") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<u32>::try_from((x1__).as_u64()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbPageDagRequest { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.max_nodes { sdk__::wipe::Wipe::wipe(x1__); } self.max_nodes = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbPageDagRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbPageDagRequest } }
pub static S__KbPageDagRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__370);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbPageDagResponse {
    MapDag(KbPageDagResponse_MapDag),
    MapFailure(KbPageDagResponse_MapFailure),
}
impl sdk__::typed::Encode for KbPageDagResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapDag(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbPageDagResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbPageDagResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapDag(<KbPageDagResponse_MapDag as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbPageDagResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbPageDagResponse { fn wipe(&mut self) { match self { Self::MapDag(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbPageDagResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbPageDagResponse } }
pub static S__KbPageDagResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__371, &P__375);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPageDagResponse_MapDag {
    pub dag: KbDag,
}
impl sdk__::typed::Encode for KbPageDagResponse_MapDag { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "dag"); sdk__::typed::Encode::encode(&self.dag, s__);  } }
impl sdk__::typed::FromValid for KbPageDagResponse_MapDag { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { dag: <KbDag as sdk__::typed::FromValid>::from_valid(v__.get("dag")?)?, }) } }
impl sdk__::wipe::Wipe for KbPageDagResponse_MapDag { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.dag); } }
impl sdk__::typed::Typed for KbPageDagResponse_MapDag { fn schema() -> &'static sdk__::schema::Node { &S__KbPageDagResponse_MapDag } }
static S__KbPageDagResponse_MapDag: sdk__::schema::Node = sdk__::schema::Node::Map(&F__376);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPageDagResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbPageDagResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbPageDagResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbPageDagResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbPageDagResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbPageDagResponse_MapFailure } }
static S__KbPageDagResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__377);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPageRender {
    pub body_obj: ::core::option::Option<Id>,
    pub body_origin: ::core::option::Option<Id>,
    pub leaves: ::std::vec::Vec<KbLeaf>,
    pub title: ::std::string::String,
    pub title_conflict: ::std::vec::Vec<::std::string::String>,
    pub tree: ::std::vec::Vec<KbNode>,
}
impl sdk__::typed::Encode for KbPageRender { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize + usize::from(self.body_obj.is_some()) + usize::from(self.body_origin.is_some())); sdk__::cbor::write_text(s__, "tree"); { let l1__ = &self.tree; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } } sdk__::cbor::write_text(s__, "title"); sdk__::cbor::write_text(s__, &self.title); sdk__::cbor::write_text(s__, "leaves"); { let l1__ = &self.leaves; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } } if let ::core::option::Option::Some(x1__) = &self.body_obj { sdk__::cbor::write_text(s__, "body_obj"); sdk__::typed::Encode::encode(x1__, s__); } if let ::core::option::Option::Some(x1__) = &self.body_origin { sdk__::cbor::write_text(s__, "body_origin"); sdk__::typed::Encode::encode(x1__, s__); } sdk__::cbor::write_text(s__, "title_conflict"); { let l1__ = &self.title_conflict; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::cbor::write_text(s__, x1__); } }  } }
impl sdk__::typed::FromValid for KbPageRender { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { body_obj: match v__.get("body_obj") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Id as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, body_origin: match v__.get("body_origin") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Id as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, leaves: { let xs1__ = (v__.get("leaves")?).as_array()?; let mut o1__: ::std::vec::Vec<KbLeaf> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<KbLeaf as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, title: ::std::string::String::from((v__.get("title")?).as_str()?), title_conflict: { let xs1__ = (v__.get("title_conflict")?).as_array()?; let mut o1__: ::std::vec::Vec<::std::string::String> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(::std::string::String::from((x1__).as_str()?)); } o1__ }, tree: { let xs1__ = (v__.get("tree")?).as_array()?; let mut o1__: ::std::vec::Vec<KbNode> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<KbNode as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, }) } }
impl sdk__::wipe::Wipe for KbPageRender { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.body_obj { sdk__::wipe::Wipe::wipe(x1__); } self.body_obj = ::core::option::Option::None; if let ::core::option::Option::Some(x1__) = &mut self.body_origin { sdk__::wipe::Wipe::wipe(x1__); } self.body_origin = ::core::option::Option::None; { let l1__ = &mut self.leaves; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } sdk__::wipe::Wipe::wipe(&mut self.title); { let l1__ = &mut self.title_conflict; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } { let l1__ = &mut self.tree; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for KbPageRender { fn schema() -> &'static sdk__::schema::Node { &S__KbPageRender } }
pub static S__KbPageRender: sdk__::schema::Node = sdk__::schema::Node::Map(&F__381);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPageTreeRequest {
    pub space: Space,
}
impl sdk__::typed::Encode for KbPageTreeRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbPageTreeRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbPageTreeRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbPageTreeRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbPageTreeRequest } }
pub static S__KbPageTreeRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__382);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbPageTreeResponse {
    MapPages(KbPageTreeResponse_MapPages),
    MapFailure(KbPageTreeResponse_MapFailure),
}
impl sdk__::typed::Encode for KbPageTreeResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapPages(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbPageTreeResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbPageTreeResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapPages(<KbPageTreeResponse_MapPages as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbPageTreeResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbPageTreeResponse { fn wipe(&mut self) { match self { Self::MapPages(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbPageTreeResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbPageTreeResponse } }
pub static S__KbPageTreeResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__383, &P__387);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPageTreeResponse_MapPages {
    pub pages: ::std::vec::Vec<KbPage>,
}
impl sdk__::typed::Encode for KbPageTreeResponse_MapPages { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "pages"); { let l1__ = &self.pages; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } }  } }
impl sdk__::typed::FromValid for KbPageTreeResponse_MapPages { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { pages: { let xs1__ = (v__.get("pages")?).as_array()?; let mut o1__: ::std::vec::Vec<KbPage> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<KbPage as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, }) } }
impl sdk__::wipe::Wipe for KbPageTreeResponse_MapPages { fn wipe(&mut self) { { let l1__ = &mut self.pages; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for KbPageTreeResponse_MapPages { fn schema() -> &'static sdk__::schema::Node { &S__KbPageTreeResponse_MapPages } }
static S__KbPageTreeResponse_MapPages: sdk__::schema::Node = sdk__::schema::Node::Map(&F__389);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPageTreeResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbPageTreeResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbPageTreeResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbPageTreeResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbPageTreeResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbPageTreeResponse_MapFailure } }
static S__KbPageTreeResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__390);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPasteMarkdownRequest {
    pub block: Id,
    pub caret: u32,
    pub md: sdk__::typed::BoundedText<1, 1048576>,
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbPasteMarkdownRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 5usize); sdk__::cbor::write_text(s__, "md"); sdk__::cbor::write_text(s__, (&self.md).as_str()); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "caret"); sdk__::cbor::write_uint(s__, u64::from(*(&self.caret))); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbPasteMarkdownRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, caret: <u32>::try_from((v__.get("caret")?).as_u64()?).ok()?, md: <sdk__::typed::BoundedText<1, 1048576>>::new((v__.get("md")?).as_str()?).ok()?, page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbPasteMarkdownRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.caret); sdk__::wipe::Wipe::wipe(&mut self.md); sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbPasteMarkdownRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbPasteMarkdownRequest } }
pub static S__KbPasteMarkdownRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__392);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbPasteMarkdownResponse {
    MapFocus(KbPasteMarkdownResponse_MapFocus),
    MapFailure(KbPasteMarkdownResponse_MapFailure),
}
impl sdk__::typed::Encode for KbPasteMarkdownResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFocus(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbPasteMarkdownResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbPasteMarkdownResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFocus(<KbPasteMarkdownResponse_MapFocus as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbPasteMarkdownResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbPasteMarkdownResponse { fn wipe(&mut self) { match self { Self::MapFocus(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbPasteMarkdownResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbPasteMarkdownResponse } }
pub static S__KbPasteMarkdownResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__393, &P__397);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPasteMarkdownResponse_MapFocus {
    pub focus: KbFocus,
}
impl sdk__::typed::Encode for KbPasteMarkdownResponse_MapFocus { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "focus"); sdk__::typed::Encode::encode(&self.focus, s__);  } }
impl sdk__::typed::FromValid for KbPasteMarkdownResponse_MapFocus { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { focus: <KbFocus as sdk__::typed::FromValid>::from_valid(v__.get("focus")?)?, }) } }
impl sdk__::wipe::Wipe for KbPasteMarkdownResponse_MapFocus { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.focus); } }
impl sdk__::typed::Typed for KbPasteMarkdownResponse_MapFocus { fn schema() -> &'static sdk__::schema::Node { &S__KbPasteMarkdownResponse_MapFocus } }
static S__KbPasteMarkdownResponse_MapFocus: sdk__::schema::Node = sdk__::schema::Node::Map(&F__398);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbPasteMarkdownResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbPasteMarkdownResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbPasteMarkdownResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbPasteMarkdownResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbPasteMarkdownResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbPasteMarkdownResponse_MapFailure } }
static S__KbPasteMarkdownResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__399);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbReplyCommentRequest {
    pub author: ::core::option::Option<sdk__::typed::BoundedText<0, 64>>,
    pub space: Space,
    pub tag: Id,
    pub text: sdk__::typed::BoundedText<1, 65536>,
}
impl sdk__::typed::Encode for KbReplyCommentRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize + usize::from(self.author.is_some())); sdk__::cbor::write_text(s__, "tag"); sdk__::typed::Encode::encode(&self.tag, s__); sdk__::cbor::write_text(s__, "text"); sdk__::cbor::write_text(s__, (&self.text).as_str()); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); if let ::core::option::Option::Some(x1__) = &self.author { sdk__::cbor::write_text(s__, "author"); sdk__::cbor::write_text(s__, (x1__).as_str()); }  } }
impl sdk__::typed::FromValid for KbReplyCommentRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { author: match v__.get("author") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<sdk__::typed::BoundedText<0, 64>>::new((x1__).as_str()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, tag: <Id as sdk__::typed::FromValid>::from_valid(v__.get("tag")?)?, text: <sdk__::typed::BoundedText<1, 65536>>::new((v__.get("text")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for KbReplyCommentRequest { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.author { sdk__::wipe::Wipe::wipe(x1__); } self.author = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.tag); sdk__::wipe::Wipe::wipe(&mut self.text); } }
impl sdk__::typed::Typed for KbReplyCommentRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbReplyCommentRequest } }
pub static S__KbReplyCommentRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__402);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbReplyCommentResponse {
    Map(KbReplyCommentResponse_Map),
    MapFailure(KbReplyCommentResponse_MapFailure),
}
impl sdk__::typed::Encode for KbReplyCommentResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbReplyCommentResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbReplyCommentResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbReplyCommentResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbReplyCommentResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbReplyCommentResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbReplyCommentResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbReplyCommentResponse } }
pub static S__KbReplyCommentResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__403, &P__407);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbReplyCommentResponse_Map {
}
impl sdk__::typed::Encode for KbReplyCommentResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbReplyCommentResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbReplyCommentResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbReplyCommentResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbReplyCommentResponse_Map } }
static S__KbReplyCommentResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__408);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbReplyCommentResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbReplyCommentResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbReplyCommentResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbReplyCommentResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbReplyCommentResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbReplyCommentResponse_MapFailure } }
static S__KbReplyCommentResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__409);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbResolveCommentRequest {
    pub page: Id,
    pub space: Space,
    pub tag: Id,
}
impl sdk__::typed::Encode for KbResolveCommentRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "tag"); sdk__::typed::Encode::encode(&self.tag, s__); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbResolveCommentRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, tag: <Id as sdk__::typed::FromValid>::from_valid(v__.get("tag")?)?, }) } }
impl sdk__::wipe::Wipe for KbResolveCommentRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.tag); } }
impl sdk__::typed::Typed for KbResolveCommentRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbResolveCommentRequest } }
pub static S__KbResolveCommentRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__410);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbResolveCommentResponse {
    Map(KbResolveCommentResponse_Map),
    MapFailure(KbResolveCommentResponse_MapFailure),
}
impl sdk__::typed::Encode for KbResolveCommentResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbResolveCommentResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbResolveCommentResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbResolveCommentResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbResolveCommentResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbResolveCommentResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbResolveCommentResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbResolveCommentResponse } }
pub static S__KbResolveCommentResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__411, &P__415);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbResolveCommentResponse_Map {
}
impl sdk__::typed::Encode for KbResolveCommentResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbResolveCommentResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbResolveCommentResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbResolveCommentResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbResolveCommentResponse_Map } }
static S__KbResolveCommentResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__416);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbResolveCommentResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbResolveCommentResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbResolveCommentResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbResolveCommentResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbResolveCommentResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbResolveCommentResponse_MapFailure } }
static S__KbResolveCommentResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__417);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbSetBlockKindRequest {
    pub block: Id,
    pub kind: sdk__::typed::BoundedText<0, 256>,
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbSetBlockKindRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "kind"); sdk__::cbor::write_text(s__, (&self.kind).as_str()); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbSetBlockKindRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, kind: <sdk__::typed::BoundedText<0, 256>>::new((v__.get("kind")?).as_str()?).ok()?, page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbSetBlockKindRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.kind); sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbSetBlockKindRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbSetBlockKindRequest } }
pub static S__KbSetBlockKindRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__419);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbSetBlockKindResponse {
    Map(KbSetBlockKindResponse_Map),
    MapFailure(KbSetBlockKindResponse_MapFailure),
}
impl sdk__::typed::Encode for KbSetBlockKindResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbSetBlockKindResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbSetBlockKindResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbSetBlockKindResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbSetBlockKindResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbSetBlockKindResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbSetBlockKindResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbSetBlockKindResponse } }
pub static S__KbSetBlockKindResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__420, &P__424);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbSetBlockKindResponse_Map {
}
impl sdk__::typed::Encode for KbSetBlockKindResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbSetBlockKindResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbSetBlockKindResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbSetBlockKindResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbSetBlockKindResponse_Map } }
static S__KbSetBlockKindResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__425);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbSetBlockKindResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbSetBlockKindResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbSetBlockKindResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbSetBlockKindResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbSetBlockKindResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbSetBlockKindResponse_MapFailure } }
static S__KbSetBlockKindResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__426);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbSetTitleRequest {
    pub page: Id,
    pub space: Space,
    pub title: sdk__::typed::BoundedText<0, 4096>,
}
impl sdk__::typed::Encode for KbSetTitleRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "title"); sdk__::cbor::write_text(s__, (&self.title).as_str());  } }
impl sdk__::typed::FromValid for KbSetTitleRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, title: <sdk__::typed::BoundedText<0, 4096>>::new((v__.get("title")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for KbSetTitleRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.title); } }
impl sdk__::typed::Typed for KbSetTitleRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbSetTitleRequest } }
pub static S__KbSetTitleRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__428);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbSetTitleResponse {
    Map(KbSetTitleResponse_Map),
    MapFailure(KbSetTitleResponse_MapFailure),
}
impl sdk__::typed::Encode for KbSetTitleResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbSetTitleResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbSetTitleResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbSetTitleResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbSetTitleResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbSetTitleResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbSetTitleResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbSetTitleResponse } }
pub static S__KbSetTitleResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__429, &P__433);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbSetTitleResponse_Map {
}
impl sdk__::typed::Encode for KbSetTitleResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbSetTitleResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbSetTitleResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbSetTitleResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbSetTitleResponse_Map } }
static S__KbSetTitleResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__434);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbSetTitleResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbSetTitleResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbSetTitleResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbSetTitleResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbSetTitleResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbSetTitleResponse_MapFailure } }
static S__KbSetTitleResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__435);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbSplitBlockRequest {
    pub block: Id,
    pub caret: u32,
    pub page: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KbSplitBlockRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "page"); sdk__::typed::Encode::encode(&self.page, s__); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "caret"); sdk__::cbor::write_uint(s__, u64::from(*(&self.caret))); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KbSplitBlockRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, caret: <u32>::try_from((v__.get("caret")?).as_u64()?).ok()?, page: <Id as sdk__::typed::FromValid>::from_valid(v__.get("page")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KbSplitBlockRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.caret); sdk__::wipe::Wipe::wipe(&mut self.page); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KbSplitBlockRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbSplitBlockRequest } }
pub static S__KbSplitBlockRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__436);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbSplitBlockResponse {
    MapFocus(KbSplitBlockResponse_MapFocus),
    MapFailure(KbSplitBlockResponse_MapFailure),
}
impl sdk__::typed::Encode for KbSplitBlockResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFocus(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbSplitBlockResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbSplitBlockResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFocus(<KbSplitBlockResponse_MapFocus as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbSplitBlockResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbSplitBlockResponse { fn wipe(&mut self) { match self { Self::MapFocus(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbSplitBlockResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbSplitBlockResponse } }
pub static S__KbSplitBlockResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__437, &P__441);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbSplitBlockResponse_MapFocus {
    pub focus: KbFocus,
}
impl sdk__::typed::Encode for KbSplitBlockResponse_MapFocus { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "focus"); sdk__::typed::Encode::encode(&self.focus, s__);  } }
impl sdk__::typed::FromValid for KbSplitBlockResponse_MapFocus { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { focus: <KbFocus as sdk__::typed::FromValid>::from_valid(v__.get("focus")?)?, }) } }
impl sdk__::wipe::Wipe for KbSplitBlockResponse_MapFocus { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.focus); } }
impl sdk__::typed::Typed for KbSplitBlockResponse_MapFocus { fn schema() -> &'static sdk__::schema::Node { &S__KbSplitBlockResponse_MapFocus } }
static S__KbSplitBlockResponse_MapFocus: sdk__::schema::Node = sdk__::schema::Node::Map(&F__442);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbSplitBlockResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbSplitBlockResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbSplitBlockResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbSplitBlockResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbSplitBlockResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbSplitBlockResponse_MapFailure } }
static S__KbSplitBlockResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__443);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbTableAddColRequest {
    pub space: Space,
    pub table: Id,
}
impl sdk__::typed::Encode for KbTableAddColRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "table"); sdk__::typed::Encode::encode(&self.table, s__);  } }
impl sdk__::typed::FromValid for KbTableAddColRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, table: <Id as sdk__::typed::FromValid>::from_valid(v__.get("table")?)?, }) } }
impl sdk__::wipe::Wipe for KbTableAddColRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.table); } }
impl sdk__::typed::Typed for KbTableAddColRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbTableAddColRequest } }
pub static S__KbTableAddColRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__444);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbTableAddColResponse {
    Map(KbTableAddColResponse_Map),
    MapFailure(KbTableAddColResponse_MapFailure),
}
impl sdk__::typed::Encode for KbTableAddColResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbTableAddColResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbTableAddColResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbTableAddColResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbTableAddColResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbTableAddColResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbTableAddColResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbTableAddColResponse } }
pub static S__KbTableAddColResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__445, &P__449);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbTableAddColResponse_Map {
}
impl sdk__::typed::Encode for KbTableAddColResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbTableAddColResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbTableAddColResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbTableAddColResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbTableAddColResponse_Map } }
static S__KbTableAddColResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__450);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbTableAddColResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbTableAddColResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbTableAddColResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbTableAddColResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbTableAddColResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbTableAddColResponse_MapFailure } }
static S__KbTableAddColResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__451);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbTableAddRowRequest {
    pub space: Space,
    pub table: Id,
}
impl sdk__::typed::Encode for KbTableAddRowRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "table"); sdk__::typed::Encode::encode(&self.table, s__);  } }
impl sdk__::typed::FromValid for KbTableAddRowRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, table: <Id as sdk__::typed::FromValid>::from_valid(v__.get("table")?)?, }) } }
impl sdk__::wipe::Wipe for KbTableAddRowRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.table); } }
impl sdk__::typed::Typed for KbTableAddRowRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbTableAddRowRequest } }
pub static S__KbTableAddRowRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__452);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbTableAddRowResponse {
    Map(KbTableAddRowResponse_Map),
    MapFailure(KbTableAddRowResponse_MapFailure),
}
impl sdk__::typed::Encode for KbTableAddRowResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbTableAddRowResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbTableAddRowResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbTableAddRowResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbTableAddRowResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbTableAddRowResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbTableAddRowResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbTableAddRowResponse } }
pub static S__KbTableAddRowResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__453, &P__457);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbTableAddRowResponse_Map {
}
impl sdk__::typed::Encode for KbTableAddRowResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbTableAddRowResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbTableAddRowResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbTableAddRowResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbTableAddRowResponse_Map } }
static S__KbTableAddRowResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__458);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbTableAddRowResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbTableAddRowResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbTableAddRowResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbTableAddRowResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbTableAddRowResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbTableAddRowResponse_MapFailure } }
static S__KbTableAddRowResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__459);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbThread {
    pub fragments: ::std::vec::Vec<KbFragment>,
    pub messages: ::std::vec::Vec<KbMessage>,
    pub tag: Id,
    pub thread_obj: Id,
}
impl sdk__::typed::Encode for KbThread { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "tag"); sdk__::typed::Encode::encode(&self.tag, s__); sdk__::cbor::write_text(s__, "messages"); { let l1__ = &self.messages; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } } sdk__::cbor::write_text(s__, "fragments"); { let l1__ = &self.fragments; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } } sdk__::cbor::write_text(s__, "thread_obj"); sdk__::typed::Encode::encode(&self.thread_obj, s__);  } }
impl sdk__::typed::FromValid for KbThread { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { fragments: { let xs1__ = (v__.get("fragments")?).as_array()?; let mut o1__: ::std::vec::Vec<KbFragment> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<KbFragment as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, messages: { let xs1__ = (v__.get("messages")?).as_array()?; let mut o1__: ::std::vec::Vec<KbMessage> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<KbMessage as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, tag: <Id as sdk__::typed::FromValid>::from_valid(v__.get("tag")?)?, thread_obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("thread_obj")?)?, }) } }
impl sdk__::wipe::Wipe for KbThread { fn wipe(&mut self) { { let l1__ = &mut self.fragments; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } { let l1__ = &mut self.messages; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } sdk__::wipe::Wipe::wipe(&mut self.tag); sdk__::wipe::Wipe::wipe(&mut self.thread_obj); } }
impl sdk__::typed::Typed for KbThread { fn schema() -> &'static sdk__::schema::Node { &S__KbThread } }
pub static S__KbThread: sdk__::schema::Node = sdk__::schema::Node::Map(&F__462);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbUnmarkRequest {
    pub block: Id,
    pub end: u32,
    pub kind: sdk__::typed::BoundedText<1, 1024>,
    pub space: Space,
    pub start: u32,
}
impl sdk__::typed::Encode for KbUnmarkRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 5usize); sdk__::cbor::write_text(s__, "end"); sdk__::cbor::write_uint(s__, u64::from(*(&self.end))); sdk__::cbor::write_text(s__, "kind"); sdk__::cbor::write_text(s__, (&self.kind).as_str()); sdk__::cbor::write_text(s__, "block"); sdk__::typed::Encode::encode(&self.block, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "start"); sdk__::cbor::write_uint(s__, u64::from(*(&self.start)));  } }
impl sdk__::typed::FromValid for KbUnmarkRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { block: <Id as sdk__::typed::FromValid>::from_valid(v__.get("block")?)?, end: <u32>::try_from((v__.get("end")?).as_u64()?).ok()?, kind: <sdk__::typed::BoundedText<1, 1024>>::new((v__.get("kind")?).as_str()?).ok()?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, start: <u32>::try_from((v__.get("start")?).as_u64()?).ok()?, }) } }
impl sdk__::wipe::Wipe for KbUnmarkRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.block); sdk__::wipe::Wipe::wipe(&mut self.end); sdk__::wipe::Wipe::wipe(&mut self.kind); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.start); } }
impl sdk__::typed::Typed for KbUnmarkRequest { fn schema() -> &'static sdk__::schema::Node { &S__KbUnmarkRequest } }
pub static S__KbUnmarkRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__464);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KbUnmarkResponse {
    Map(KbUnmarkResponse_Map),
    MapFailure(KbUnmarkResponse_MapFailure),
}
impl sdk__::typed::Encode for KbUnmarkResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KbUnmarkResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KbUnmarkResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<KbUnmarkResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KbUnmarkResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KbUnmarkResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KbUnmarkResponse { fn schema() -> &'static sdk__::schema::Node { &S__KbUnmarkResponse } }
pub static S__KbUnmarkResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__465, &P__469);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbUnmarkResponse_Map {
}
impl sdk__::typed::Encode for KbUnmarkResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for KbUnmarkResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KbUnmarkResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KbUnmarkResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__KbUnmarkResponse_Map } }
static S__KbUnmarkResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__470);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KbUnmarkResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KbUnmarkResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KbUnmarkResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KbUnmarkResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KbUnmarkResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KbUnmarkResponse_MapFailure } }
static S__KbUnmarkResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__471);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeysRequest {
    pub obj: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for KeysRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KeysRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KeysRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KeysRequest { fn schema() -> &'static sdk__::schema::Node { &S__KeysRequest } }
pub static S__KeysRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__472);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeysResponse {
    MapKeys(KeysResponse_MapKeys),
    MapFailure(KeysResponse_MapFailure),
}
impl sdk__::typed::Encode for KeysResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapKeys(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KeysResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KeysResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapKeys(<KeysResponse_MapKeys as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<KeysResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KeysResponse { fn wipe(&mut self) { match self { Self::MapKeys(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KeysResponse { fn schema() -> &'static sdk__::schema::Node { &S__KeysResponse } }
pub static S__KeysResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__473, &P__477);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeysResponse_MapKeys {
    pub keys: ::std::vec::Vec<::std::string::String>,
}
impl sdk__::typed::Encode for KeysResponse_MapKeys { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "keys"); { let l1__ = &self.keys; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::cbor::write_text(s__, x1__); } }  } }
impl sdk__::typed::FromValid for KeysResponse_MapKeys { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { keys: { let xs1__ = (v__.get("keys")?).as_array()?; let mut o1__: ::std::vec::Vec<::std::string::String> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(::std::string::String::from((x1__).as_str()?)); } o1__ }, }) } }
impl sdk__::wipe::Wipe for KeysResponse_MapKeys { fn wipe(&mut self) { { let l1__ = &mut self.keys; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for KeysResponse_MapKeys { fn schema() -> &'static sdk__::schema::Node { &S__KeysResponse_MapKeys } }
static S__KeysResponse_MapKeys: sdk__::schema::Node = sdk__::schema::Node::Map(&F__479);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeysResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KeysResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KeysResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KeysResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KeysResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KeysResponse_MapFailure } }
static S__KeysResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__480);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Kind {
    Kv,
    Seq,
}
impl sdk__::typed::Encode for Kind { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Kv => { sdk__::cbor::write_text(s__, "kv"); } Self::Seq => { sdk__::cbor::write_text(s__, "seq"); } } } }
impl sdk__::typed::FromValid for Kind { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__Kind, v__)? { 0 => ::core::option::Option::Some(Self::Kv), 1 => ::core::option::Option::Some(Self::Seq), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for Kind { fn wipe(&mut self) { match self { Self::Kv => {} Self::Seq => {} }} }
impl sdk__::typed::Typed for Kind { fn schema() -> &'static sdk__::schema::Node { &S__Kind } }
pub static S__Kind: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__483, &P__487);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvObject {
    pub obj: Id,
    pub origin: Id,
}
impl sdk__::typed::Encode for KvObject { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "origin"); sdk__::typed::Encode::encode(&self.origin, s__);  } }
impl sdk__::typed::FromValid for KvObject { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, origin: <Id as sdk__::typed::FromValid>::from_valid(v__.get("origin")?)?, }) } }
impl sdk__::wipe::Wipe for KvObject { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.origin); } }
impl sdk__::typed::Typed for KvObject { fn schema() -> &'static sdk__::schema::Node { &S__KvObject } }
pub static S__KvObject: sdk__::schema::Node = sdk__::schema::Node::Map(&F__488);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvObjectsRequest {
    pub space: Space,
}
impl sdk__::typed::Encode for KvObjectsRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for KvObjectsRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for KvObjectsRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for KvObjectsRequest { fn schema() -> &'static sdk__::schema::Node { &S__KvObjectsRequest } }
pub static S__KvObjectsRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__489);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvObjectsResponse {
    MapFailure(KvObjectsResponse_MapFailure),
    MapObjects(KvObjectsResponse_MapObjects),
}
impl sdk__::typed::Encode for KvObjectsResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapObjects(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KvObjectsResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KvObjectsResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<KvObjectsResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapObjects(<KvObjectsResponse_MapObjects as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KvObjectsResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapObjects(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KvObjectsResponse { fn schema() -> &'static sdk__::schema::Node { &S__KvObjectsResponse } }
pub static S__KvObjectsResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__490, &P__494);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvObjectsResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for KvObjectsResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for KvObjectsResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for KvObjectsResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for KvObjectsResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__KvObjectsResponse_MapFailure } }
static S__KvObjectsResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__495);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvObjectsResponse_MapObjects {
    pub objects: ::std::vec::Vec<KvObject>,
}
impl sdk__::typed::Encode for KvObjectsResponse_MapObjects { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "objects"); { let l1__ = &self.objects; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } }  } }
impl sdk__::typed::FromValid for KvObjectsResponse_MapObjects { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { objects: { let xs1__ = (v__.get("objects")?).as_array()?; let mut o1__: ::std::vec::Vec<KvObject> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<KvObject as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, }) } }
impl sdk__::wipe::Wipe for KvObjectsResponse_MapObjects { fn wipe(&mut self) { { let l1__ = &mut self.objects; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for KvObjectsResponse_MapObjects { fn schema() -> &'static sdk__::schema::Node { &S__KvObjectsResponse_MapObjects } }
static S__KvObjectsResponse_MapObjects: sdk__::schema::Node = sdk__::schema::Node::Map(&F__497);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvValue {
    MapRef(KvValue_MapRef),
    MapString(KvValue_MapString),
    True(KvValue_True),
}
impl sdk__::typed::Encode for KvValue { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapRef(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapString(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::True(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for KvValue { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__KvValue, v__)? { 0 => ::core::option::Option::Some(Self::MapRef(<KvValue_MapRef as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapString(<KvValue_MapString as sdk__::typed::FromValid>::from_valid(v__)?)), 2 => ::core::option::Option::Some(Self::True(<KvValue_True as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for KvValue { fn wipe(&mut self) { match self { Self::MapRef(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapString(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::True(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for KvValue { fn schema() -> &'static sdk__::schema::Node { &S__KvValue } }
pub static S__KvValue: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__498, &P__505);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvValue_MapRef {
    pub r#ref: Id,
}
impl sdk__::typed::Encode for KvValue_MapRef { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "ref"); sdk__::typed::Encode::encode(&self.r#ref, s__);  } }
impl sdk__::typed::FromValid for KvValue_MapRef { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { r#ref: <Id as sdk__::typed::FromValid>::from_valid(v__.get("ref")?)?, }) } }
impl sdk__::wipe::Wipe for KvValue_MapRef { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.r#ref); } }
impl sdk__::typed::Typed for KvValue_MapRef { fn schema() -> &'static sdk__::schema::Node { &S__KvValue_MapRef } }
static S__KvValue_MapRef: sdk__::schema::Node = sdk__::schema::Node::Map(&F__506);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvValue_MapString {
    pub string: ::std::string::String,
}
impl sdk__::typed::Encode for KvValue_MapString { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "string"); sdk__::cbor::write_text(s__, &self.string);  } }
impl sdk__::typed::FromValid for KvValue_MapString { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { string: ::std::string::String::from((v__.get("string")?).as_str()?), }) } }
impl sdk__::wipe::Wipe for KvValue_MapString { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.string); } }
impl sdk__::typed::Typed for KvValue_MapString { fn schema() -> &'static sdk__::schema::Node { &S__KvValue_MapString } }
static S__KvValue_MapString: sdk__::schema::Node = sdk__::schema::Node::Map(&F__507);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvValue_True {
}
impl sdk__::typed::Encode for KvValue_True { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "deleted"); sdk__::cbor::write_bool(s__, true);  } }
impl sdk__::typed::FromValid for KvValue_True { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for KvValue_True { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for KvValue_True { fn schema() -> &'static sdk__::schema::Node { &S__KvValue_True } }
static S__KvValue_True: sdk__::schema::Node = sdk__::schema::Node::Map(&F__509);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaveSpaceRequest {
    pub space: Space,
}
impl sdk__::typed::Encode for LeaveSpaceRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for LeaveSpaceRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for LeaveSpaceRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for LeaveSpaceRequest { fn schema() -> &'static sdk__::schema::Node { &S__LeaveSpaceRequest } }
pub static S__LeaveSpaceRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__510);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeaveSpaceResponse {
    Map(LeaveSpaceResponse_Map),
    MapFailure(LeaveSpaceResponse_MapFailure),
}
impl sdk__::typed::Encode for LeaveSpaceResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for LeaveSpaceResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__LeaveSpaceResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<LeaveSpaceResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<LeaveSpaceResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for LeaveSpaceResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for LeaveSpaceResponse { fn schema() -> &'static sdk__::schema::Node { &S__LeaveSpaceResponse } }
pub static S__LeaveSpaceResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__511, &P__515);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaveSpaceResponse_Map {
}
impl sdk__::typed::Encode for LeaveSpaceResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for LeaveSpaceResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for LeaveSpaceResponse_Map { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for LeaveSpaceResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__LeaveSpaceResponse_Map } }
static S__LeaveSpaceResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__516);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaveSpaceResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for LeaveSpaceResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for LeaveSpaceResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for LeaveSpaceResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for LeaveSpaceResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__LeaveSpaceResponse_MapFailure } }
static S__LeaveSpaceResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__517);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListSpacesRequest {
}
impl sdk__::typed::Encode for ListSpacesRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for ListSpacesRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for ListSpacesRequest { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for ListSpacesRequest { fn schema() -> &'static sdk__::schema::Node { &S__ListSpacesRequest } }
pub static S__ListSpacesRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__518);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListSpacesResponse {
    pub joined: ::std::vec::Vec<Space>,
    pub spaces: ::std::vec::Vec<Space>,
}
impl sdk__::typed::Encode for ListSpacesResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "joined"); { let l1__ = &self.joined; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } } sdk__::cbor::write_text(s__, "spaces"); { let l1__ = &self.spaces; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } }  } }
impl sdk__::typed::FromValid for ListSpacesResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { joined: { let xs1__ = (v__.get("joined")?).as_array()?; let mut o1__: ::std::vec::Vec<Space> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<Space as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, spaces: { let xs1__ = (v__.get("spaces")?).as_array()?; let mut o1__: ::std::vec::Vec<Space> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<Space as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, }) } }
impl sdk__::wipe::Wipe for ListSpacesResponse { fn wipe(&mut self) { { let l1__ = &mut self.joined; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } { let l1__ = &mut self.spaces; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for ListSpacesResponse { fn schema() -> &'static sdk__::schema::Node { &S__ListSpacesResponse } }
pub static S__ListSpacesResponse: sdk__::schema::Node = sdk__::schema::Node::Map(&F__521);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mark {
    pub kind: ::std::string::String,
    pub values: ::std::vec::Vec<::std::string::String>,
}
impl sdk__::typed::Encode for Mark { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "kind"); sdk__::cbor::write_text(s__, &self.kind); sdk__::cbor::write_text(s__, "values"); { let l1__ = &self.values; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::cbor::write_text(s__, x1__); } }  } }
impl sdk__::typed::FromValid for Mark { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { kind: ::std::string::String::from((v__.get("kind")?).as_str()?), values: { let xs1__ = (v__.get("values")?).as_array()?; let mut o1__: ::std::vec::Vec<::std::string::String> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(::std::string::String::from((x1__).as_str()?)); } o1__ }, }) } }
impl sdk__::wipe::Wipe for Mark { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.kind); { let l1__ = &mut self.values; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for Mark { fn schema() -> &'static sdk__::schema::Node { &S__Mark } }
pub static S__Mark: sdk__::schema::Node = sdk__::schema::Node::Map(&F__523);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkRangeRequest {
    pub closed: ::core::option::Option<bool>,
    pub end: u32,
    pub kind: sdk__::typed::BoundedText<1, 1024>,
    pub obj: Id,
    pub space: Space,
    pub start: u32,
    pub value: sdk__::typed::BoundedText<0, 65536>,
}
impl sdk__::typed::Encode for MarkRangeRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 6usize + usize::from(self.closed.is_some())); sdk__::cbor::write_text(s__, "end"); sdk__::cbor::write_uint(s__, u64::from(*(&self.end))); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "kind"); sdk__::cbor::write_text(s__, (&self.kind).as_str()); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "start"); sdk__::cbor::write_uint(s__, u64::from(*(&self.start))); sdk__::cbor::write_text(s__, "value"); sdk__::cbor::write_text(s__, (&self.value).as_str()); if let ::core::option::Option::Some(x1__) = &self.closed { sdk__::cbor::write_text(s__, "closed"); sdk__::cbor::write_bool(s__, *(x1__)); }  } }
impl sdk__::typed::FromValid for MarkRangeRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { closed: match v__.get("closed") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some((x1__).as_bool()?), ::core::option::Option::None => ::core::option::Option::None }, end: <u32>::try_from((v__.get("end")?).as_u64()?).ok()?, kind: <sdk__::typed::BoundedText<1, 1024>>::new((v__.get("kind")?).as_str()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, start: <u32>::try_from((v__.get("start")?).as_u64()?).ok()?, value: <sdk__::typed::BoundedText<0, 65536>>::new((v__.get("value")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for MarkRangeRequest { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.closed { sdk__::wipe::Wipe::wipe(x1__); } self.closed = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.end); sdk__::wipe::Wipe::wipe(&mut self.kind); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.start); sdk__::wipe::Wipe::wipe(&mut self.value); } }
impl sdk__::typed::Typed for MarkRangeRequest { fn schema() -> &'static sdk__::schema::Node { &S__MarkRangeRequest } }
pub static S__MarkRangeRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__526);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MarkRangeResponse {
    MapOp(MarkRangeResponse_MapOp),
    MapFailure(MarkRangeResponse_MapFailure),
}
impl sdk__::typed::Encode for MarkRangeResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapOp(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for MarkRangeResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__MarkRangeResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapOp(<MarkRangeResponse_MapOp as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<MarkRangeResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for MarkRangeResponse { fn wipe(&mut self) { match self { Self::MapOp(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for MarkRangeResponse { fn schema() -> &'static sdk__::schema::Node { &S__MarkRangeResponse } }
pub static S__MarkRangeResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__527, &P__531);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkRangeResponse_MapOp {
    pub op: Id,
}
impl sdk__::typed::Encode for MarkRangeResponse_MapOp { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "op"); sdk__::typed::Encode::encode(&self.op, s__);  } }
impl sdk__::typed::FromValid for MarkRangeResponse_MapOp { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { op: <Id as sdk__::typed::FromValid>::from_valid(v__.get("op")?)?, }) } }
impl sdk__::wipe::Wipe for MarkRangeResponse_MapOp { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.op); } }
impl sdk__::typed::Typed for MarkRangeResponse_MapOp { fn schema() -> &'static sdk__::schema::Node { &S__MarkRangeResponse_MapOp } }
static S__MarkRangeResponse_MapOp: sdk__::schema::Node = sdk__::schema::Node::Map(&F__532);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkRangeResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for MarkRangeResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for MarkRangeResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for MarkRangeResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for MarkRangeResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__MarkRangeResponse_MapFailure } }
static S__MarkRangeResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__533);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkedSpansRequest {
    pub obj: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for MarkedSpansRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for MarkedSpansRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for MarkedSpansRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for MarkedSpansRequest { fn schema() -> &'static sdk__::schema::Node { &S__MarkedSpansRequest } }
pub static S__MarkedSpansRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__534);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MarkedSpansResponse {
    MapSpans(MarkedSpansResponse_MapSpans),
    MapFailure(MarkedSpansResponse_MapFailure),
}
impl sdk__::typed::Encode for MarkedSpansResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapSpans(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for MarkedSpansResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__MarkedSpansResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapSpans(<MarkedSpansResponse_MapSpans as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<MarkedSpansResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for MarkedSpansResponse { fn wipe(&mut self) { match self { Self::MapSpans(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for MarkedSpansResponse { fn schema() -> &'static sdk__::schema::Node { &S__MarkedSpansResponse } }
pub static S__MarkedSpansResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__535, &P__539);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkedSpansResponse_MapSpans {
    pub spans: ::std::vec::Vec<Span>,
}
impl sdk__::typed::Encode for MarkedSpansResponse_MapSpans { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "spans"); { let l1__ = &self.spans; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } }  } }
impl sdk__::typed::FromValid for MarkedSpansResponse_MapSpans { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { spans: { let xs1__ = (v__.get("spans")?).as_array()?; let mut o1__: ::std::vec::Vec<Span> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<Span as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, }) } }
impl sdk__::wipe::Wipe for MarkedSpansResponse_MapSpans { fn wipe(&mut self) { { let l1__ = &mut self.spans; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for MarkedSpansResponse_MapSpans { fn schema() -> &'static sdk__::schema::Node { &S__MarkedSpansResponse_MapSpans } }
static S__MarkedSpansResponse_MapSpans: sdk__::schema::Node = sdk__::schema::Node::Map(&F__541);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkedSpansResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for MarkedSpansResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for MarkedSpansResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for MarkedSpansResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for MarkedSpansResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__MarkedSpansResponse_MapFailure } }
static S__MarkedSpansResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__542);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveElementRequest {
    pub from: u32,
    pub obj: Id,
    pub space: Space,
    pub to_slot: u32,
}
impl sdk__::typed::Encode for MoveElementRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "from"); sdk__::cbor::write_uint(s__, u64::from(*(&self.from))); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "to_slot"); sdk__::cbor::write_uint(s__, u64::from(*(&self.to_slot)));  } }
impl sdk__::typed::FromValid for MoveElementRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { from: <u32>::try_from((v__.get("from")?).as_u64()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, to_slot: <u32>::try_from((v__.get("to_slot")?).as_u64()?).ok()?, }) } }
impl sdk__::wipe::Wipe for MoveElementRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.from); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.to_slot); } }
impl sdk__::typed::Typed for MoveElementRequest { fn schema() -> &'static sdk__::schema::Node { &S__MoveElementRequest } }
pub static S__MoveElementRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__543);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MoveElementResponse {
    Map(MoveElementResponse_Map),
    MapFailure(MoveElementResponse_MapFailure),
}
impl sdk__::typed::Encode for MoveElementResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for MoveElementResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__MoveElementResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<MoveElementResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<MoveElementResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for MoveElementResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for MoveElementResponse { fn schema() -> &'static sdk__::schema::Node { &S__MoveElementResponse } }
pub static S__MoveElementResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__544, &P__548);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveElementResponse_Map {
    pub op: ::core::option::Option<Id>,
}
impl sdk__::typed::Encode for MoveElementResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize + usize::from(self.op.is_some())); if let ::core::option::Option::Some(x1__) = &self.op { sdk__::cbor::write_text(s__, "op"); sdk__::typed::Encode::encode(x1__, s__); }  } }
impl sdk__::typed::FromValid for MoveElementResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { op: match v__.get("op") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Id as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for MoveElementResponse_Map { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.op { sdk__::wipe::Wipe::wipe(x1__); } self.op = ::core::option::Option::None; } }
impl sdk__::typed::Typed for MoveElementResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__MoveElementResponse_Map } }
static S__MoveElementResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__549);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveElementResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for MoveElementResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for MoveElementResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for MoveElementResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for MoveElementResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__MoveElementResponse_MapFailure } }
static S__MoveElementResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__550);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NetworkState {
    Failed,
    Online,
    Offline,
    Stopped,
    Unbound,
    Degraded,
    Starting,
    Disconnected,
}
impl sdk__::typed::Encode for NetworkState { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Failed => { sdk__::cbor::write_text(s__, "failed"); } Self::Online => { sdk__::cbor::write_text(s__, "online"); } Self::Offline => { sdk__::cbor::write_text(s__, "offline"); } Self::Stopped => { sdk__::cbor::write_text(s__, "stopped"); } Self::Unbound => { sdk__::cbor::write_text(s__, "unbound"); } Self::Degraded => { sdk__::cbor::write_text(s__, "degraded"); } Self::Starting => { sdk__::cbor::write_text(s__, "starting"); } Self::Disconnected => { sdk__::cbor::write_text(s__, "disconnected"); } } } }
impl sdk__::typed::FromValid for NetworkState { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__NetworkState, v__)? { 0 => ::core::option::Option::Some(Self::Failed), 1 => ::core::option::Option::Some(Self::Online), 2 => ::core::option::Option::Some(Self::Offline), 3 => ::core::option::Option::Some(Self::Stopped), 4 => ::core::option::Option::Some(Self::Unbound), 5 => ::core::option::Option::Some(Self::Degraded), 6 => ::core::option::Option::Some(Self::Starting), 7 => ::core::option::Option::Some(Self::Disconnected), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for NetworkState { fn wipe(&mut self) { match self { Self::Failed => {} Self::Online => {} Self::Offline => {} Self::Stopped => {} Self::Unbound => {} Self::Degraded => {} Self::Starting => {} Self::Disconnected => {} }} }
impl sdk__::typed::Typed for NetworkState { fn schema() -> &'static sdk__::schema::Node { &S__NetworkState } }
pub static S__NetworkState: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__559, &P__569);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NetworkStateChangedEvent {
    pub detail: ::core::option::Option<sdk__::typed::BoundedText<1, 512>>,
    pub network: NetworkState,
}
impl sdk__::typed::Encode for NetworkStateChangedEvent { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize + usize::from(self.detail.is_some())); if let ::core::option::Option::Some(x1__) = &self.detail { sdk__::cbor::write_text(s__, "detail"); sdk__::cbor::write_text(s__, (x1__).as_str()); } sdk__::cbor::write_text(s__, "network"); sdk__::typed::Encode::encode(&self.network, s__);  } }
impl sdk__::typed::FromValid for NetworkStateChangedEvent { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { detail: match v__.get("detail") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<sdk__::typed::BoundedText<1, 512>>::new((x1__).as_str()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, network: <NetworkState as sdk__::typed::FromValid>::from_valid(v__.get("network")?)?, }) } }
impl sdk__::wipe::Wipe for NetworkStateChangedEvent { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.detail { sdk__::wipe::Wipe::wipe(x1__); } self.detail = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.network); } }
impl sdk__::typed::Typed for NetworkStateChangedEvent { fn schema() -> &'static sdk__::schema::Node { &S__NetworkStateChangedEvent } }
impl sdk__::provider::Event for NetworkStateChangedEvent { const EVENT_ID: &'static ::core::ffi::CStr = c"hashweb.network_state_changed_event"; }
pub static S__NetworkStateChangedEvent: sdk__::schema::Node = sdk__::schema::Node::Map(&F__571);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectKindRequest {
    pub obj: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for ObjectKindRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for ObjectKindRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for ObjectKindRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for ObjectKindRequest { fn schema() -> &'static sdk__::schema::Node { &S__ObjectKindRequest } }
pub static S__ObjectKindRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__572);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObjectKindResponse {
    Map(ObjectKindResponse_Map),
    MapFailure(ObjectKindResponse_MapFailure),
}
impl sdk__::typed::Encode for ObjectKindResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for ObjectKindResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__ObjectKindResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<ObjectKindResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<ObjectKindResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for ObjectKindResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for ObjectKindResponse { fn schema() -> &'static sdk__::schema::Node { &S__ObjectKindResponse } }
pub static S__ObjectKindResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__573, &P__577);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectKindResponse_Map {
    pub kind: ::core::option::Option<Kind>,
}
impl sdk__::typed::Encode for ObjectKindResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize + usize::from(self.kind.is_some())); if let ::core::option::Option::Some(x1__) = &self.kind { sdk__::cbor::write_text(s__, "kind"); sdk__::typed::Encode::encode(x1__, s__); }  } }
impl sdk__::typed::FromValid for ObjectKindResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { kind: match v__.get("kind") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Kind as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for ObjectKindResponse_Map { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.kind { sdk__::wipe::Wipe::wipe(x1__); } self.kind = ::core::option::Option::None; } }
impl sdk__::typed::Typed for ObjectKindResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__ObjectKindResponse_Map } }
static S__ObjectKindResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__578);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectKindResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for ObjectKindResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for ObjectKindResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for ObjectKindResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for ObjectKindResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__ObjectKindResponse_MapFailure } }
static S__ObjectKindResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__579);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenObjectRequest {
    pub kind: Kind,
    pub origin: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for OpenObjectRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "kind"); sdk__::typed::Encode::encode(&self.kind, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "origin"); sdk__::typed::Encode::encode(&self.origin, s__);  } }
impl sdk__::typed::FromValid for OpenObjectRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { kind: <Kind as sdk__::typed::FromValid>::from_valid(v__.get("kind")?)?, origin: <Id as sdk__::typed::FromValid>::from_valid(v__.get("origin")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for OpenObjectRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.kind); sdk__::wipe::Wipe::wipe(&mut self.origin); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for OpenObjectRequest { fn schema() -> &'static sdk__::schema::Node { &S__OpenObjectRequest } }
pub static S__OpenObjectRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__580);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OpenObjectResponse {
    MapObj(OpenObjectResponse_MapObj),
    MapFailure(OpenObjectResponse_MapFailure),
}
impl sdk__::typed::Encode for OpenObjectResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapObj(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for OpenObjectResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__OpenObjectResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapObj(<OpenObjectResponse_MapObj as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<OpenObjectResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for OpenObjectResponse { fn wipe(&mut self) { match self { Self::MapObj(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for OpenObjectResponse { fn schema() -> &'static sdk__::schema::Node { &S__OpenObjectResponse } }
pub static S__OpenObjectResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__581, &P__585);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenObjectResponse_MapObj {
    pub obj: Id,
}
impl sdk__::typed::Encode for OpenObjectResponse_MapObj { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__);  } }
impl sdk__::typed::FromValid for OpenObjectResponse_MapObj { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, }) } }
impl sdk__::wipe::Wipe for OpenObjectResponse_MapObj { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.obj); } }
impl sdk__::typed::Typed for OpenObjectResponse_MapObj { fn schema() -> &'static sdk__::schema::Node { &S__OpenObjectResponse_MapObj } }
static S__OpenObjectResponse_MapObj: sdk__::schema::Node = sdk__::schema::Node::Map(&F__586);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenObjectResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for OpenObjectResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for OpenObjectResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for OpenObjectResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for OpenObjectResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__OpenObjectResponse_MapFailure } }
static S__OpenObjectResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__587);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlaceRequest {
    pub obj: Id,
    pub placed_at: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for PlaceRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "placed_at"); sdk__::typed::Encode::encode(&self.placed_at, s__);  } }
impl sdk__::typed::FromValid for PlaceRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, placed_at: <Id as sdk__::typed::FromValid>::from_valid(v__.get("placed_at")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for PlaceRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.placed_at); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for PlaceRequest { fn schema() -> &'static sdk__::schema::Node { &S__PlaceRequest } }
pub static S__PlaceRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__588);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlaceResponse {
    MapOp(PlaceResponse_MapOp),
    MapFailure(PlaceResponse_MapFailure),
}
impl sdk__::typed::Encode for PlaceResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapOp(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for PlaceResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__PlaceResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapOp(<PlaceResponse_MapOp as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<PlaceResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for PlaceResponse { fn wipe(&mut self) { match self { Self::MapOp(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for PlaceResponse { fn schema() -> &'static sdk__::schema::Node { &S__PlaceResponse } }
pub static S__PlaceResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__589, &P__593);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlaceResponse_MapOp {
    pub op: Id,
}
impl sdk__::typed::Encode for PlaceResponse_MapOp { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "op"); sdk__::typed::Encode::encode(&self.op, s__);  } }
impl sdk__::typed::FromValid for PlaceResponse_MapOp { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { op: <Id as sdk__::typed::FromValid>::from_valid(v__.get("op")?)?, }) } }
impl sdk__::wipe::Wipe for PlaceResponse_MapOp { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.op); } }
impl sdk__::typed::Typed for PlaceResponse_MapOp { fn schema() -> &'static sdk__::schema::Node { &S__PlaceResponse_MapOp } }
static S__PlaceResponse_MapOp: sdk__::schema::Node = sdk__::schema::Node::Map(&F__594);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlaceResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for PlaceResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for PlaceResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for PlaceResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for PlaceResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__PlaceResponse_MapFailure } }
static S__PlaceResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__595);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementRequest {
    pub obj: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for PlacementRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for PlacementRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for PlacementRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for PlacementRequest { fn schema() -> &'static sdk__::schema::Node { &S__PlacementRequest } }
pub static S__PlacementRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__596);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlacementResponse {
    MapFailure(PlacementResponse_MapFailure),
    MapPlacement(PlacementResponse_MapPlacement),
}
impl sdk__::typed::Encode for PlacementResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapPlacement(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for PlacementResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__PlacementResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<PlacementResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapPlacement(<PlacementResponse_MapPlacement as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for PlacementResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapPlacement(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for PlacementResponse { fn schema() -> &'static sdk__::schema::Node { &S__PlacementResponse } }
pub static S__PlacementResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__597, &P__601);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for PlacementResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for PlacementResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for PlacementResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for PlacementResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__PlacementResponse_MapFailure } }
static S__PlacementResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__602);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementResponse_MapPlacement {
    pub placement: Register,
}
impl sdk__::typed::Encode for PlacementResponse_MapPlacement { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "placement"); sdk__::typed::Encode::encode(&self.placement, s__);  } }
impl sdk__::typed::FromValid for PlacementResponse_MapPlacement { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { placement: <Register as sdk__::typed::FromValid>::from_valid(v__.get("placement")?)?, }) } }
impl sdk__::wipe::Wipe for PlacementResponse_MapPlacement { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.placement); } }
impl sdk__::typed::Typed for PlacementResponse_MapPlacement { fn schema() -> &'static sdk__::schema::Node { &S__PlacementResponse_MapPlacement } }
static S__PlacementResponse_MapPlacement: sdk__::schema::Node = sdk__::schema::Node::Map(&F__603);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PositionOfRequest {
    pub element: Id,
    pub obj: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for PositionOfRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "element"); sdk__::typed::Encode::encode(&self.element, s__);  } }
impl sdk__::typed::FromValid for PositionOfRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { element: <Id as sdk__::typed::FromValid>::from_valid(v__.get("element")?)?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for PositionOfRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.element); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for PositionOfRequest { fn schema() -> &'static sdk__::schema::Node { &S__PositionOfRequest } }
pub static S__PositionOfRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__604);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PositionOfResponse {
    Map(PositionOfResponse_Map),
    MapFailure(PositionOfResponse_MapFailure),
}
impl sdk__::typed::Encode for PositionOfResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for PositionOfResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__PositionOfResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<PositionOfResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<PositionOfResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for PositionOfResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for PositionOfResponse { fn schema() -> &'static sdk__::schema::Node { &S__PositionOfResponse } }
pub static S__PositionOfResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__605, &P__609);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PositionOfResponse_Map {
    pub index: ::core::option::Option<u32>,
}
impl sdk__::typed::Encode for PositionOfResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize + usize::from(self.index.is_some())); if let ::core::option::Option::Some(x1__) = &self.index { sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(x1__))); }  } }
impl sdk__::typed::FromValid for PositionOfResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: match v__.get("index") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<u32>::try_from((x1__).as_u64()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for PositionOfResponse_Map { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.index { sdk__::wipe::Wipe::wipe(x1__); } self.index = ::core::option::Option::None; } }
impl sdk__::typed::Typed for PositionOfResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__PositionOfResponse_Map } }
static S__PositionOfResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__610);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PositionOfResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for PositionOfResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for PositionOfResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for PositionOfResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for PositionOfResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__PositionOfResponse_MapFailure } }
static S__PositionOfResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__611);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PresenceRequest {
    pub space: Space,
}
impl sdk__::typed::Encode for PresenceRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for PresenceRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for PresenceRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for PresenceRequest { fn schema() -> &'static sdk__::schema::Node { &S__PresenceRequest } }
pub static S__PresenceRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__612);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PresenceResponse {
    MapPeers(PresenceResponse_MapPeers),
    MapFailure(PresenceResponse_MapFailure),
}
impl sdk__::typed::Encode for PresenceResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapPeers(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for PresenceResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__PresenceResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapPeers(<PresenceResponse_MapPeers as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<PresenceResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for PresenceResponse { fn wipe(&mut self) { match self { Self::MapPeers(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for PresenceResponse { fn schema() -> &'static sdk__::schema::Node { &S__PresenceResponse } }
pub static S__PresenceResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__613, &P__617);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PresenceResponse_MapPeers {
    pub peers: ::std::vec::Vec<::std::string::String>,
}
impl sdk__::typed::Encode for PresenceResponse_MapPeers { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "peers"); { let l1__ = &self.peers; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::cbor::write_text(s__, x1__); } }  } }
impl sdk__::typed::FromValid for PresenceResponse_MapPeers { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { peers: { let xs1__ = (v__.get("peers")?).as_array()?; let mut o1__: ::std::vec::Vec<::std::string::String> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(::std::string::String::from((x1__).as_str()?)); } o1__ }, }) } }
impl sdk__::wipe::Wipe for PresenceResponse_MapPeers { fn wipe(&mut self) { { let l1__ = &mut self.peers; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for PresenceResponse_MapPeers { fn schema() -> &'static sdk__::schema::Node { &S__PresenceResponse_MapPeers } }
static S__PresenceResponse_MapPeers: sdk__::schema::Node = sdk__::schema::Node::Map(&F__619);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PresenceResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for PresenceResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for PresenceResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for PresenceResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for PresenceResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__PresenceResponse_MapFailure } }
static S__PresenceResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__620);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProvideBytesRequest {
    pub bytes: sdk__::typed::BoundedBytes<0, 16777216>,
    pub space: Space,
}
impl sdk__::typed::Encode for ProvideBytesRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "bytes"); sdk__::cbor::write_bytes(s__, (&self.bytes).as_bytes()); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for ProvideBytesRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { bytes: <sdk__::typed::BoundedBytes<0, 16777216>>::new((v__.get("bytes")?).as_bytes()?).ok()?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for ProvideBytesRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.bytes); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for ProvideBytesRequest { fn schema() -> &'static sdk__::schema::Node { &S__ProvideBytesRequest } }
pub static S__ProvideBytesRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__622);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProvideBytesResponse {
    MapFailure(ProvideBytesResponse_MapFailure),
    MapArtifact(ProvideBytesResponse_MapArtifact),
}
impl sdk__::typed::Encode for ProvideBytesResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapArtifact(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for ProvideBytesResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__ProvideBytesResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<ProvideBytesResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapArtifact(<ProvideBytesResponse_MapArtifact as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for ProvideBytesResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapArtifact(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for ProvideBytesResponse { fn schema() -> &'static sdk__::schema::Node { &S__ProvideBytesResponse } }
pub static S__ProvideBytesResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__623, &P__627);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProvideBytesResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for ProvideBytesResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for ProvideBytesResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for ProvideBytesResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for ProvideBytesResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__ProvideBytesResponse_MapFailure } }
static S__ProvideBytesResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__628);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProvideBytesResponse_MapArtifact {
    pub artifact: Id,
}
impl sdk__::typed::Encode for ProvideBytesResponse_MapArtifact { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "artifact"); sdk__::typed::Encode::encode(&self.artifact, s__);  } }
impl sdk__::typed::FromValid for ProvideBytesResponse_MapArtifact { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { artifact: <Id as sdk__::typed::FromValid>::from_valid(v__.get("artifact")?)?, }) } }
impl sdk__::wipe::Wipe for ProvideBytesResponse_MapArtifact { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.artifact); } }
impl sdk__::typed::Typed for ProvideBytesResponse_MapArtifact { fn schema() -> &'static sdk__::schema::Node { &S__ProvideBytesResponse_MapArtifact } }
static S__ProvideBytesResponse_MapArtifact: sdk__::schema::Node = sdk__::schema::Node::Map(&F__629);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PutRequest {
    pub key: sdk__::typed::BoundedText<0, 65536>,
    pub obj: Id,
    pub space: Space,
    pub value: PutValue,
}
impl sdk__::typed::Encode for PutRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "key"); sdk__::cbor::write_text(s__, (&self.key).as_str()); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "value"); sdk__::typed::Encode::encode(&self.value, s__);  } }
impl sdk__::typed::FromValid for PutRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { key: <sdk__::typed::BoundedText<0, 65536>>::new((v__.get("key")?).as_str()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, value: <PutValue as sdk__::typed::FromValid>::from_valid(v__.get("value")?)?, }) } }
impl sdk__::wipe::Wipe for PutRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.key); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.value); } }
impl sdk__::typed::Typed for PutRequest { fn schema() -> &'static sdk__::schema::Node { &S__PutRequest } }
pub static S__PutRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__631);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutResponse {
    MapOp(PutResponse_MapOp),
    MapFailure(PutResponse_MapFailure),
}
impl sdk__::typed::Encode for PutResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapOp(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for PutResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__PutResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapOp(<PutResponse_MapOp as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<PutResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for PutResponse { fn wipe(&mut self) { match self { Self::MapOp(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for PutResponse { fn schema() -> &'static sdk__::schema::Node { &S__PutResponse } }
pub static S__PutResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__632, &P__636);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PutResponse_MapOp {
    pub op: Id,
}
impl sdk__::typed::Encode for PutResponse_MapOp { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "op"); sdk__::typed::Encode::encode(&self.op, s__);  } }
impl sdk__::typed::FromValid for PutResponse_MapOp { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { op: <Id as sdk__::typed::FromValid>::from_valid(v__.get("op")?)?, }) } }
impl sdk__::wipe::Wipe for PutResponse_MapOp { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.op); } }
impl sdk__::typed::Typed for PutResponse_MapOp { fn schema() -> &'static sdk__::schema::Node { &S__PutResponse_MapOp } }
static S__PutResponse_MapOp: sdk__::schema::Node = sdk__::schema::Node::Map(&F__637);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PutResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for PutResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for PutResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for PutResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for PutResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__PutResponse_MapFailure } }
static S__PutResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__638);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutValue {
    MapRef(PutValue_MapRef),
    MapString(PutValue_MapString),
}
impl sdk__::typed::Encode for PutValue { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapRef(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapString(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for PutValue { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__PutValue, v__)? { 0 => ::core::option::Option::Some(Self::MapRef(<PutValue_MapRef as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapString(<PutValue_MapString as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for PutValue { fn wipe(&mut self) { match self { Self::MapRef(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapString(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for PutValue { fn schema() -> &'static sdk__::schema::Node { &S__PutValue } }
pub static S__PutValue: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__639, &P__643);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PutValue_MapRef {
    pub r#ref: Id,
}
impl sdk__::typed::Encode for PutValue_MapRef { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "ref"); sdk__::typed::Encode::encode(&self.r#ref, s__);  } }
impl sdk__::typed::FromValid for PutValue_MapRef { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { r#ref: <Id as sdk__::typed::FromValid>::from_valid(v__.get("ref")?)?, }) } }
impl sdk__::wipe::Wipe for PutValue_MapRef { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.r#ref); } }
impl sdk__::typed::Typed for PutValue_MapRef { fn schema() -> &'static sdk__::schema::Node { &S__PutValue_MapRef } }
static S__PutValue_MapRef: sdk__::schema::Node = sdk__::schema::Node::Map(&F__644);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PutValue_MapString {
    pub string: sdk__::typed::BoundedText<0, 1048576>,
}
impl sdk__::typed::Encode for PutValue_MapString { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "string"); sdk__::cbor::write_text(s__, (&self.string).as_str());  } }
impl sdk__::typed::FromValid for PutValue_MapString { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { string: <sdk__::typed::BoundedText<0, 1048576>>::new((v__.get("string")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for PutValue_MapString { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.string); } }
impl sdk__::typed::Typed for PutValue_MapString { fn schema() -> &'static sdk__::schema::Node { &S__PutValue_MapString } }
static S__PutValue_MapString: sdk__::schema::Node = sdk__::schema::Node::Map(&F__646);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadKeyRequest {
    pub key: sdk__::typed::BoundedText<0, 65536>,
    pub obj: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for ReadKeyRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 3usize); sdk__::cbor::write_text(s__, "key"); sdk__::cbor::write_text(s__, (&self.key).as_str()); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for ReadKeyRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { key: <sdk__::typed::BoundedText<0, 65536>>::new((v__.get("key")?).as_str()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for ReadKeyRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.key); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for ReadKeyRequest { fn schema() -> &'static sdk__::schema::Node { &S__ReadKeyRequest } }
pub static S__ReadKeyRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__648);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadKeyResponse {
    MapValues(ReadKeyResponse_MapValues),
    MapFailure(ReadKeyResponse_MapFailure),
}
impl sdk__::typed::Encode for ReadKeyResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapValues(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for ReadKeyResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__ReadKeyResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapValues(<ReadKeyResponse_MapValues as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<ReadKeyResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for ReadKeyResponse { fn wipe(&mut self) { match self { Self::MapValues(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for ReadKeyResponse { fn schema() -> &'static sdk__::schema::Node { &S__ReadKeyResponse } }
pub static S__ReadKeyResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__649, &P__653);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadKeyResponse_MapValues {
    pub values: ::std::vec::Vec<KvValue>,
}
impl sdk__::typed::Encode for ReadKeyResponse_MapValues { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "values"); { let l1__ = &self.values; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } }  } }
impl sdk__::typed::FromValid for ReadKeyResponse_MapValues { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { values: { let xs1__ = (v__.get("values")?).as_array()?; let mut o1__: ::std::vec::Vec<KvValue> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<KvValue as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, }) } }
impl sdk__::wipe::Wipe for ReadKeyResponse_MapValues { fn wipe(&mut self) { { let l1__ = &mut self.values; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for ReadKeyResponse_MapValues { fn schema() -> &'static sdk__::schema::Node { &S__ReadKeyResponse_MapValues } }
static S__ReadKeyResponse_MapValues: sdk__::schema::Node = sdk__::schema::Node::Map(&F__655);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadKeyResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for ReadKeyResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for ReadKeyResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for ReadKeyResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for ReadKeyResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__ReadKeyResponse_MapFailure } }
static S__ReadKeyResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__656);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Register {
    pub chain: ::std::vec::Vec<Id>,
    pub conflicted: bool,
    pub empty: bool,
    pub heads: ::std::vec::Vec<Id>,
}
impl sdk__::typed::Encode for Register { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "chain"); { let l1__ = &self.chain; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } } sdk__::cbor::write_text(s__, "empty"); sdk__::cbor::write_bool(s__, *(&self.empty)); sdk__::cbor::write_text(s__, "heads"); { let l1__ = &self.heads; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } } sdk__::cbor::write_text(s__, "conflicted"); sdk__::cbor::write_bool(s__, *(&self.conflicted));  } }
impl sdk__::typed::FromValid for Register { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { chain: { let xs1__ = (v__.get("chain")?).as_array()?; let mut o1__: ::std::vec::Vec<Id> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<Id as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, conflicted: (v__.get("conflicted")?).as_bool()?, empty: (v__.get("empty")?).as_bool()?, heads: { let xs1__ = (v__.get("heads")?).as_array()?; let mut o1__: ::std::vec::Vec<Id> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<Id as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, }) } }
impl sdk__::wipe::Wipe for Register { fn wipe(&mut self) { { let l1__ = &mut self.chain; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } sdk__::wipe::Wipe::wipe(&mut self.conflicted); sdk__::wipe::Wipe::wipe(&mut self.empty); { let l1__ = &mut self.heads; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } } }
impl sdk__::typed::Typed for Register { fn schema() -> &'static sdk__::schema::Node { &S__Register } }
pub static S__Register: sdk__::schema::Node = sdk__::schema::Node::Map(&F__659);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolveArtifactRequest {
    pub artifact: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for ResolveArtifactRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "artifact"); sdk__::typed::Encode::encode(&self.artifact, s__);  } }
impl sdk__::typed::FromValid for ResolveArtifactRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { artifact: <Id as sdk__::typed::FromValid>::from_valid(v__.get("artifact")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for ResolveArtifactRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.artifact); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for ResolveArtifactRequest { fn schema() -> &'static sdk__::schema::Node { &S__ResolveArtifactRequest } }
pub static S__ResolveArtifactRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__660);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolveArtifactResponse {
    MapFailure(ResolveArtifactResponse_MapFailure),
    Map(ResolveArtifactResponse_Map),
}
impl sdk__::typed::Encode for ResolveArtifactResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for ResolveArtifactResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__ResolveArtifactResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<ResolveArtifactResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::Map(<ResolveArtifactResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for ResolveArtifactResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for ResolveArtifactResponse { fn schema() -> &'static sdk__::schema::Node { &S__ResolveArtifactResponse } }
pub static S__ResolveArtifactResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__661, &P__665);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolveArtifactResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for ResolveArtifactResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for ResolveArtifactResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for ResolveArtifactResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for ResolveArtifactResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__ResolveArtifactResponse_MapFailure } }
static S__ResolveArtifactResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__666);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolveArtifactResponse_Map {
    pub artifact: ::core::option::Option<::std::vec::Vec<u8>>,
}
impl sdk__::typed::Encode for ResolveArtifactResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize + usize::from(self.artifact.is_some())); if let ::core::option::Option::Some(x1__) = &self.artifact { sdk__::cbor::write_text(s__, "artifact"); sdk__::cbor::write_bytes(s__, x1__); }  } }
impl sdk__::typed::FromValid for ResolveArtifactResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { artifact: match v__.get("artifact") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some((x1__).as_bytes()?.to_vec()), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for ResolveArtifactResponse_Map { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.artifact { sdk__::wipe::Wipe::wipe(x1__); } self.artifact = ::core::option::Option::None; } }
impl sdk__::typed::Typed for ResolveArtifactResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__ResolveArtifactResponse_Map } }
static S__ResolveArtifactResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__667);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolveBytesRequest {
    pub artifact: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for ResolveBytesRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "artifact"); sdk__::typed::Encode::encode(&self.artifact, s__);  } }
impl sdk__::typed::FromValid for ResolveBytesRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { artifact: <Id as sdk__::typed::FromValid>::from_valid(v__.get("artifact")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for ResolveBytesRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.artifact); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for ResolveBytesRequest { fn schema() -> &'static sdk__::schema::Node { &S__ResolveBytesRequest } }
pub static S__ResolveBytesRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__668);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolveBytesResponse {
    Map(ResolveBytesResponse_Map),
    MapFailure(ResolveBytesResponse_MapFailure),
}
impl sdk__::typed::Encode for ResolveBytesResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for ResolveBytesResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__ResolveBytesResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<ResolveBytesResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<ResolveBytesResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for ResolveBytesResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for ResolveBytesResponse { fn schema() -> &'static sdk__::schema::Node { &S__ResolveBytesResponse } }
pub static S__ResolveBytesResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__669, &P__673);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolveBytesResponse_Map {
    pub bytes: ::core::option::Option<::std::vec::Vec<u8>>,
}
impl sdk__::typed::Encode for ResolveBytesResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize + usize::from(self.bytes.is_some())); if let ::core::option::Option::Some(x1__) = &self.bytes { sdk__::cbor::write_text(s__, "bytes"); sdk__::cbor::write_bytes(s__, x1__); }  } }
impl sdk__::typed::FromValid for ResolveBytesResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { bytes: match v__.get("bytes") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some((x1__).as_bytes()?.to_vec()), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for ResolveBytesResponse_Map { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.bytes { sdk__::wipe::Wipe::wipe(x1__); } self.bytes = ::core::option::Option::None; } }
impl sdk__::typed::Typed for ResolveBytesResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__ResolveBytesResponse_Map } }
static S__ResolveBytesResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__674);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolveBytesResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for ResolveBytesResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for ResolveBytesResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for ResolveBytesResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for ResolveBytesResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__ResolveBytesResponse_MapFailure } }
static S__ResolveBytesResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__675);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetOfflineRequest {
    pub offline: bool,
}
impl sdk__::typed::Encode for SetOfflineRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "offline"); sdk__::cbor::write_bool(s__, *(&self.offline));  } }
impl sdk__::typed::FromValid for SetOfflineRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { offline: (v__.get("offline")?).as_bool()?, }) } }
impl sdk__::wipe::Wipe for SetOfflineRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.offline); } }
impl sdk__::typed::Typed for SetOfflineRequest { fn schema() -> &'static sdk__::schema::Node { &S__SetOfflineRequest } }
pub static S__SetOfflineRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__676);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetOfflineResponse {
    pub offline: bool,
}
impl sdk__::typed::Encode for SetOfflineResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "offline"); sdk__::cbor::write_bool(s__, *(&self.offline));  } }
impl sdk__::typed::FromValid for SetOfflineResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { offline: (v__.get("offline")?).as_bool()?, }) } }
impl sdk__::wipe::Wipe for SetOfflineResponse { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.offline); } }
impl sdk__::typed::Typed for SetOfflineResponse { fn schema() -> &'static sdk__::schema::Node { &S__SetOfflineResponse } }
pub static S__SetOfflineResponse: sdk__::schema::Node = sdk__::schema::Node::Map(&F__677);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotRequest {
    pub space: Space,
}
impl sdk__::typed::Encode for SnapshotRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for SnapshotRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for SnapshotRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for SnapshotRequest { fn schema() -> &'static sdk__::schema::Node { &S__SnapshotRequest } }
pub static S__SnapshotRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__678);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapshotResponse {
    MapFailure(SnapshotResponse_MapFailure),
    MapSnapshot(SnapshotResponse_MapSnapshot),
}
impl sdk__::typed::Encode for SnapshotResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapSnapshot(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for SnapshotResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__SnapshotResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapFailure(<SnapshotResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapSnapshot(<SnapshotResponse_MapSnapshot as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for SnapshotResponse { fn wipe(&mut self) { match self { Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapSnapshot(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for SnapshotResponse { fn schema() -> &'static sdk__::schema::Node { &S__SnapshotResponse } }
pub static S__SnapshotResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__679, &P__683);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for SnapshotResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for SnapshotResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for SnapshotResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for SnapshotResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__SnapshotResponse_MapFailure } }
static S__SnapshotResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__684);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotResponse_MapSnapshot {
    pub snapshot: ::std::vec::Vec<u8>,
}
impl sdk__::typed::Encode for SnapshotResponse_MapSnapshot { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "snapshot"); sdk__::cbor::write_bytes(s__, &self.snapshot);  } }
impl sdk__::typed::FromValid for SnapshotResponse_MapSnapshot { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { snapshot: (v__.get("snapshot")?).as_bytes()?.to_vec(), }) } }
impl sdk__::wipe::Wipe for SnapshotResponse_MapSnapshot { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.snapshot); } }
impl sdk__::typed::Typed for SnapshotResponse_MapSnapshot { fn schema() -> &'static sdk__::schema::Node { &S__SnapshotResponse_MapSnapshot } }
static S__SnapshotResponse_MapSnapshot: sdk__::schema::Node = sdk__::schema::Node::Map(&F__685);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Space(pub sdk__::typed::BoundedText<1, 64>);
impl sdk__::typed::Encode for Space { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_text(s__, (&self.0).as_str()); } }
impl sdk__::typed::FromValid for Space { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self(<sdk__::typed::BoundedText<1, 64>>::new((v__).as_str()?).ok()?)) } }
impl sdk__::wipe::Wipe for Space { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.0);} }
impl sdk__::typed::Typed for Space { fn schema() -> &'static sdk__::schema::Node { &S__Space } }
pub static S__Space: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 64 });
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpaceHealth {
    pub cursors: u64,
    pub dropped_frames: u64,
    pub last_dropped_bytes: u64,
    pub objects: u64,
    pub peers: u64,
    pub send_failures: u64,
}
impl sdk__::typed::Encode for SpaceHealth { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 6usize); sdk__::cbor::write_text(s__, "peers"); sdk__::cbor::write_uint(s__, *(&self.peers)); sdk__::cbor::write_text(s__, "cursors"); sdk__::cbor::write_uint(s__, *(&self.cursors)); sdk__::cbor::write_text(s__, "objects"); sdk__::cbor::write_uint(s__, *(&self.objects)); sdk__::cbor::write_text(s__, "send_failures"); sdk__::cbor::write_uint(s__, *(&self.send_failures)); sdk__::cbor::write_text(s__, "dropped_frames"); sdk__::cbor::write_uint(s__, *(&self.dropped_frames)); sdk__::cbor::write_text(s__, "last_dropped_bytes"); sdk__::cbor::write_uint(s__, *(&self.last_dropped_bytes));  } }
impl sdk__::typed::FromValid for SpaceHealth { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { cursors: (v__.get("cursors")?).as_u64()?, dropped_frames: (v__.get("dropped_frames")?).as_u64()?, last_dropped_bytes: (v__.get("last_dropped_bytes")?).as_u64()?, objects: (v__.get("objects")?).as_u64()?, peers: (v__.get("peers")?).as_u64()?, send_failures: (v__.get("send_failures")?).as_u64()?, }) } }
impl sdk__::wipe::Wipe for SpaceHealth { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.cursors); sdk__::wipe::Wipe::wipe(&mut self.dropped_frames); sdk__::wipe::Wipe::wipe(&mut self.last_dropped_bytes); sdk__::wipe::Wipe::wipe(&mut self.objects); sdk__::wipe::Wipe::wipe(&mut self.peers); sdk__::wipe::Wipe::wipe(&mut self.send_failures); } }
impl sdk__::typed::Typed for SpaceHealth { fn schema() -> &'static sdk__::schema::Node { &S__SpaceHealth } }
pub static S__SpaceHealth: sdk__::schema::Node = sdk__::schema::Node::Map(&F__686);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpaceJoinedEvent {
    pub space: Space,
}
impl sdk__::typed::Encode for SpaceJoinedEvent { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for SpaceJoinedEvent { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for SpaceJoinedEvent { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for SpaceJoinedEvent { fn schema() -> &'static sdk__::schema::Node { &S__SpaceJoinedEvent } }
impl sdk__::provider::Event for SpaceJoinedEvent { const EVENT_ID: &'static ::core::ffi::CStr = c"hashweb.space_joined_event"; }
pub static S__SpaceJoinedEvent: sdk__::schema::Node = sdk__::schema::Node::Map(&F__687);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpaceStatusRequest {
    pub space: Space,
}
impl sdk__::typed::Encode for SpaceStatusRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for SpaceStatusRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for SpaceStatusRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for SpaceStatusRequest { fn schema() -> &'static sdk__::schema::Node { &S__SpaceStatusRequest } }
pub static S__SpaceStatusRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__688);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SpaceStatusResponse {
    MapStatus(SpaceStatusResponse_MapStatus),
    MapFailure(SpaceStatusResponse_MapFailure),
}
impl sdk__::typed::Encode for SpaceStatusResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapStatus(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for SpaceStatusResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__SpaceStatusResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapStatus(<SpaceStatusResponse_MapStatus as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<SpaceStatusResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for SpaceStatusResponse { fn wipe(&mut self) { match self { Self::MapStatus(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for SpaceStatusResponse { fn schema() -> &'static sdk__::schema::Node { &S__SpaceStatusResponse } }
pub static S__SpaceStatusResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__689, &P__693);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpaceStatusResponse_MapStatus {
    pub status: SpaceHealth,
}
impl sdk__::typed::Encode for SpaceStatusResponse_MapStatus { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "status"); sdk__::typed::Encode::encode(&self.status, s__);  } }
impl sdk__::typed::FromValid for SpaceStatusResponse_MapStatus { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { status: <SpaceHealth as sdk__::typed::FromValid>::from_valid(v__.get("status")?)?, }) } }
impl sdk__::wipe::Wipe for SpaceStatusResponse_MapStatus { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.status); } }
impl sdk__::typed::Typed for SpaceStatusResponse_MapStatus { fn schema() -> &'static sdk__::schema::Node { &S__SpaceStatusResponse_MapStatus } }
static S__SpaceStatusResponse_MapStatus: sdk__::schema::Node = sdk__::schema::Node::Map(&F__694);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpaceStatusResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for SpaceStatusResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for SpaceStatusResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for SpaceStatusResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for SpaceStatusResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__SpaceStatusResponse_MapFailure } }
static S__SpaceStatusResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__695);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    pub marks: ::std::vec::Vec<Mark>,
    pub text: ::std::string::String,
}
impl sdk__::typed::Encode for Span { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "text"); sdk__::cbor::write_text(s__, &self.text); sdk__::cbor::write_text(s__, "marks"); { let l1__ = &self.marks; sdk__::cbor::write_array_head(s__, l1__.len()); for x1__ in l1__.iter() { sdk__::typed::Encode::encode(x1__, s__); } }  } }
impl sdk__::typed::FromValid for Span { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { marks: { let xs1__ = (v__.get("marks")?).as_array()?; let mut o1__: ::std::vec::Vec<Mark> = ::std::vec::Vec::with_capacity(xs1__.len()); for x1__ in xs1__ { o1__.push(<Mark as sdk__::typed::FromValid>::from_valid(x1__)?); } o1__ }, text: ::std::string::String::from((v__.get("text")?).as_str()?), }) } }
impl sdk__::wipe::Wipe for Span { fn wipe(&mut self) { { let l1__ = &mut self.marks; for x1__ in l1__.iter_mut() { sdk__::wipe::Wipe::wipe(x1__); } sdk__::typed::wipe_storage(l1__); } sdk__::wipe::Wipe::wipe(&mut self.text); } }
impl sdk__::typed::Typed for Span { fn schema() -> &'static sdk__::schema::Node { &S__Span } }
pub static S__Span: sdk__::schema::Node = sdk__::schema::Node::Map(&F__697);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatusRequest {
}
impl sdk__::typed::Encode for StatusRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize);  } }
impl sdk__::typed::FromValid for StatusRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { }) } }
impl sdk__::wipe::Wipe for StatusRequest { fn wipe(&mut self) { } }
impl sdk__::typed::Typed for StatusRequest { fn schema() -> &'static sdk__::schema::Node { &S__StatusRequest } }
pub static S__StatusRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__698);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatusResponse {
    pub detail: ::core::option::Option<sdk__::typed::BoundedText<1, 512>>,
    pub dropped_frames: u64,
    pub joined: u64,
    pub max_frame: u64,
    pub network: NetworkState,
    pub send_failures: u64,
}
impl sdk__::typed::Encode for StatusResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 5usize + usize::from(self.detail.is_some())); if let ::core::option::Option::Some(x1__) = &self.detail { sdk__::cbor::write_text(s__, "detail"); sdk__::cbor::write_text(s__, (x1__).as_str()); } sdk__::cbor::write_text(s__, "joined"); sdk__::cbor::write_uint(s__, *(&self.joined)); sdk__::cbor::write_text(s__, "network"); sdk__::typed::Encode::encode(&self.network, s__); sdk__::cbor::write_text(s__, "max_frame"); sdk__::cbor::write_uint(s__, *(&self.max_frame)); sdk__::cbor::write_text(s__, "send_failures"); sdk__::cbor::write_uint(s__, *(&self.send_failures)); sdk__::cbor::write_text(s__, "dropped_frames"); sdk__::cbor::write_uint(s__, *(&self.dropped_frames));  } }
impl sdk__::typed::FromValid for StatusResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { detail: match v__.get("detail") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<sdk__::typed::BoundedText<1, 512>>::new((x1__).as_str()?).ok()?), ::core::option::Option::None => ::core::option::Option::None }, dropped_frames: (v__.get("dropped_frames")?).as_u64()?, joined: (v__.get("joined")?).as_u64()?, max_frame: (v__.get("max_frame")?).as_u64()?, network: <NetworkState as sdk__::typed::FromValid>::from_valid(v__.get("network")?)?, send_failures: (v__.get("send_failures")?).as_u64()?, }) } }
impl sdk__::wipe::Wipe for StatusResponse { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.detail { sdk__::wipe::Wipe::wipe(x1__); } self.detail = ::core::option::Option::None; sdk__::wipe::Wipe::wipe(&mut self.dropped_frames); sdk__::wipe::Wipe::wipe(&mut self.joined); sdk__::wipe::Wipe::wipe(&mut self.max_frame); sdk__::wipe::Wipe::wipe(&mut self.network); sdk__::wipe::Wipe::wipe(&mut self.send_failures); } }
impl sdk__::typed::Typed for StatusResponse { fn schema() -> &'static sdk__::schema::Node { &S__StatusResponse } }
pub static S__StatusResponse: sdk__::schema::Node = sdk__::schema::Node::Map(&F__700);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextInsertRequest {
    pub index: u32,
    pub obj: Id,
    pub space: Space,
    pub text: sdk__::typed::BoundedText<1, 1048576>,
}
impl sdk__::typed::Encode for TextInsertRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "text"); sdk__::cbor::write_text(s__, (&self.text).as_str()); sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index))); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for TextInsertRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, text: <sdk__::typed::BoundedText<1, 1048576>>::new((v__.get("text")?).as_str()?).ok()?, }) } }
impl sdk__::wipe::Wipe for TextInsertRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.index); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.text); } }
impl sdk__::typed::Typed for TextInsertRequest { fn schema() -> &'static sdk__::schema::Node { &S__TextInsertRequest } }
pub static S__TextInsertRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__702);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TextInsertResponse {
    MapOp(TextInsertResponse_MapOp),
    MapFailure(TextInsertResponse_MapFailure),
}
impl sdk__::typed::Encode for TextInsertResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapOp(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for TextInsertResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__TextInsertResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapOp(<TextInsertResponse_MapOp as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<TextInsertResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for TextInsertResponse { fn wipe(&mut self) { match self { Self::MapOp(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for TextInsertResponse { fn schema() -> &'static sdk__::schema::Node { &S__TextInsertResponse } }
pub static S__TextInsertResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__703, &P__707);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextInsertResponse_MapOp {
    pub op: Id,
}
impl sdk__::typed::Encode for TextInsertResponse_MapOp { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "op"); sdk__::typed::Encode::encode(&self.op, s__);  } }
impl sdk__::typed::FromValid for TextInsertResponse_MapOp { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { op: <Id as sdk__::typed::FromValid>::from_valid(v__.get("op")?)?, }) } }
impl sdk__::wipe::Wipe for TextInsertResponse_MapOp { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.op); } }
impl sdk__::typed::Typed for TextInsertResponse_MapOp { fn schema() -> &'static sdk__::schema::Node { &S__TextInsertResponse_MapOp } }
static S__TextInsertResponse_MapOp: sdk__::schema::Node = sdk__::schema::Node::Map(&F__708);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextInsertResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for TextInsertResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for TextInsertResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for TextInsertResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for TextInsertResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__TextInsertResponse_MapFailure } }
static S__TextInsertResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__709);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextRemoveRequest {
    pub index: u32,
    pub len: u32,
    pub obj: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for TextRemoveRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 4usize); sdk__::cbor::write_text(s__, "len"); sdk__::cbor::write_uint(s__, u64::from(*(&self.len))); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "index"); sdk__::cbor::write_uint(s__, u64::from(*(&self.index))); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for TextRemoveRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { index: <u32>::try_from((v__.get("index")?).as_u64()?).ok()?, len: <u32>::try_from((v__.get("len")?).as_u64()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for TextRemoveRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.index); sdk__::wipe::Wipe::wipe(&mut self.len); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for TextRemoveRequest { fn schema() -> &'static sdk__::schema::Node { &S__TextRemoveRequest } }
pub static S__TextRemoveRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__710);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TextRemoveResponse {
    Map(TextRemoveResponse_Map),
    MapFailure(TextRemoveResponse_MapFailure),
}
impl sdk__::typed::Encode for TextRemoveResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::Map(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for TextRemoveResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__TextRemoveResponse, v__)? { 0 => ::core::option::Option::Some(Self::Map(<TextRemoveResponse_Map as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<TextRemoveResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for TextRemoveResponse { fn wipe(&mut self) { match self { Self::Map(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for TextRemoveResponse { fn schema() -> &'static sdk__::schema::Node { &S__TextRemoveResponse } }
pub static S__TextRemoveResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__711, &P__715);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextRemoveResponse_Map {
    pub op: ::core::option::Option<Id>,
}
impl sdk__::typed::Encode for TextRemoveResponse_Map { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 0usize + usize::from(self.op.is_some())); if let ::core::option::Option::Some(x1__) = &self.op { sdk__::cbor::write_text(s__, "op"); sdk__::typed::Encode::encode(x1__, s__); }  } }
impl sdk__::typed::FromValid for TextRemoveResponse_Map { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { op: match v__.get("op") { ::core::option::Option::Some(x1__) => ::core::option::Option::Some(<Id as sdk__::typed::FromValid>::from_valid(x1__)?), ::core::option::Option::None => ::core::option::Option::None }, }) } }
impl sdk__::wipe::Wipe for TextRemoveResponse_Map { fn wipe(&mut self) { if let ::core::option::Option::Some(x1__) = &mut self.op { sdk__::wipe::Wipe::wipe(x1__); } self.op = ::core::option::Option::None; } }
impl sdk__::typed::Typed for TextRemoveResponse_Map { fn schema() -> &'static sdk__::schema::Node { &S__TextRemoveResponse_Map } }
static S__TextRemoveResponse_Map: sdk__::schema::Node = sdk__::schema::Node::Map(&F__716);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextRemoveResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for TextRemoveResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for TextRemoveResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for TextRemoveResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for TextRemoveResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__TextRemoveResponse_MapFailure } }
static S__TextRemoveResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__717);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextRequest {
    pub obj: Id,
    pub space: Space,
}
impl sdk__::typed::Encode for TextRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 2usize); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__);  } }
impl sdk__::typed::FromValid for TextRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, }) } }
impl sdk__::wipe::Wipe for TextRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); } }
impl sdk__::typed::Typed for TextRequest { fn schema() -> &'static sdk__::schema::Node { &S__TextRequest } }
pub static S__TextRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__718);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TextResponse {
    MapText(TextResponse_MapText),
    MapFailure(TextResponse_MapFailure),
}
impl sdk__::typed::Encode for TextResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapText(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for TextResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__TextResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapText(<TextResponse_MapText as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<TextResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for TextResponse { fn wipe(&mut self) { match self { Self::MapText(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for TextResponse { fn schema() -> &'static sdk__::schema::Node { &S__TextResponse } }
pub static S__TextResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__719, &P__723);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextResponse_MapText {
    pub text: ::std::string::String,
}
impl sdk__::typed::Encode for TextResponse_MapText { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "text"); sdk__::cbor::write_text(s__, &self.text);  } }
impl sdk__::typed::FromValid for TextResponse_MapText { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { text: ::std::string::String::from((v__.get("text")?).as_str()?), }) } }
impl sdk__::wipe::Wipe for TextResponse_MapText { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.text); } }
impl sdk__::typed::Typed for TextResponse_MapText { fn schema() -> &'static sdk__::schema::Node { &S__TextResponse_MapText } }
static S__TextResponse_MapText: sdk__::schema::Node = sdk__::schema::Node::Map(&F__724);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for TextResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for TextResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for TextResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for TextResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__TextResponse_MapFailure } }
static S__TextResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__725);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnmarkRangeRequest {
    pub end: u32,
    pub kind: sdk__::typed::BoundedText<1, 1024>,
    pub obj: Id,
    pub space: Space,
    pub start: u32,
}
impl sdk__::typed::Encode for UnmarkRangeRequest { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 5usize); sdk__::cbor::write_text(s__, "end"); sdk__::cbor::write_uint(s__, u64::from(*(&self.end))); sdk__::cbor::write_text(s__, "obj"); sdk__::typed::Encode::encode(&self.obj, s__); sdk__::cbor::write_text(s__, "kind"); sdk__::cbor::write_text(s__, (&self.kind).as_str()); sdk__::cbor::write_text(s__, "space"); sdk__::typed::Encode::encode(&self.space, s__); sdk__::cbor::write_text(s__, "start"); sdk__::cbor::write_uint(s__, u64::from(*(&self.start)));  } }
impl sdk__::typed::FromValid for UnmarkRangeRequest { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { end: <u32>::try_from((v__.get("end")?).as_u64()?).ok()?, kind: <sdk__::typed::BoundedText<1, 1024>>::new((v__.get("kind")?).as_str()?).ok()?, obj: <Id as sdk__::typed::FromValid>::from_valid(v__.get("obj")?)?, space: <Space as sdk__::typed::FromValid>::from_valid(v__.get("space")?)?, start: <u32>::try_from((v__.get("start")?).as_u64()?).ok()?, }) } }
impl sdk__::wipe::Wipe for UnmarkRangeRequest { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.end); sdk__::wipe::Wipe::wipe(&mut self.kind); sdk__::wipe::Wipe::wipe(&mut self.obj); sdk__::wipe::Wipe::wipe(&mut self.space); sdk__::wipe::Wipe::wipe(&mut self.start); } }
impl sdk__::typed::Typed for UnmarkRangeRequest { fn schema() -> &'static sdk__::schema::Node { &S__UnmarkRangeRequest } }
pub static S__UnmarkRangeRequest: sdk__::schema::Node = sdk__::schema::Node::Map(&F__727);
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UnmarkRangeResponse {
    MapOp(UnmarkRangeResponse_MapOp),
    MapFailure(UnmarkRangeResponse_MapFailure),
}
impl sdk__::typed::Encode for UnmarkRangeResponse { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { match self { Self::MapOp(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } Self::MapFailure(x1__) => { sdk__::typed::Encode::encode(x1__, s__); } } } }
impl sdk__::typed::FromValid for UnmarkRangeResponse { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { match sdk__::schema::select_arm(&S__UnmarkRangeResponse, v__)? { 0 => ::core::option::Option::Some(Self::MapOp(<UnmarkRangeResponse_MapOp as sdk__::typed::FromValid>::from_valid(v__)?)), 1 => ::core::option::Option::Some(Self::MapFailure(<UnmarkRangeResponse_MapFailure as sdk__::typed::FromValid>::from_valid(v__)?)), _ => ::core::option::Option::None } } }
impl sdk__::wipe::Wipe for UnmarkRangeResponse { fn wipe(&mut self) { match self { Self::MapOp(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } Self::MapFailure(x1__) => { sdk__::wipe::Wipe::wipe(x1__); } }} }
impl sdk__::typed::Typed for UnmarkRangeResponse { fn schema() -> &'static sdk__::schema::Node { &S__UnmarkRangeResponse } }
pub static S__UnmarkRangeResponse: sdk__::schema::Node = sdk__::schema::Node::Choice(&I__728, &P__732);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnmarkRangeResponse_MapOp {
    pub op: Id,
}
impl sdk__::typed::Encode for UnmarkRangeResponse_MapOp { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "op"); sdk__::typed::Encode::encode(&self.op, s__);  } }
impl sdk__::typed::FromValid for UnmarkRangeResponse_MapOp { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { op: <Id as sdk__::typed::FromValid>::from_valid(v__.get("op")?)?, }) } }
impl sdk__::wipe::Wipe for UnmarkRangeResponse_MapOp { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.op); } }
impl sdk__::typed::Typed for UnmarkRangeResponse_MapOp { fn schema() -> &'static sdk__::schema::Node { &S__UnmarkRangeResponse_MapOp } }
static S__UnmarkRangeResponse_MapOp: sdk__::schema::Node = sdk__::schema::Node::Map(&F__733);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnmarkRangeResponse_MapFailure {
    pub failure: Failure,
}
impl sdk__::typed::Encode for UnmarkRangeResponse_MapFailure { fn encode(&self, s__: &mut dyn sdk__::cbor::Sink) { sdk__::cbor::write_map_head(s__, 1usize); sdk__::cbor::write_text(s__, "failure"); sdk__::typed::Encode::encode(&self.failure, s__);  } }
impl sdk__::typed::FromValid for UnmarkRangeResponse_MapFailure { fn from_valid(v__: &sdk__::cbor::Value) -> ::core::option::Option<Self> { ::core::option::Option::Some(Self { failure: <Failure as sdk__::typed::FromValid>::from_valid(v__.get("failure")?)?, }) } }
impl sdk__::wipe::Wipe for UnmarkRangeResponse_MapFailure { fn wipe(&mut self) { sdk__::wipe::Wipe::wipe(&mut self.failure); } }
impl sdk__::typed::Typed for UnmarkRangeResponse_MapFailure { fn schema() -> &'static sdk__::schema::Node { &S__UnmarkRangeResponse_MapFailure } }
static S__UnmarkRangeResponse_MapFailure: sdk__::schema::Node = sdk__::schema::Node::Map(&F__734);
static N__1: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 2, max: 4096 });
static F__2: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "state", optional: false, node: &N__1 }];
static I__3: [&sdk__::schema::Node; 2] = [&S__AnnouncePresenceResponse_Map, &S__AnnouncePresenceResponse_MapFailure];
static P__4: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__5: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__6: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__4) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__5) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__7: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__6);
static F__8: [sdk__::schema::Field; 0] = [];
static F__9: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__10: sdk__::schema::Node = sdk__::schema::Node::Bytes(sdk__::schema::Size { min: 1, max: 16777216 });
static F__11: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "frame", optional: false, node: &N__10 }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__12: [&sdk__::schema::Node; 2] = [&S__ApplyFrameResponse_Map, &S__ApplyFrameResponse_MapFailure];
static P__13: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__14: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__15: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__13) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__14) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__16: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__15);
static F__17: [sdk__::schema::Field; 0] = [];
static F__18: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__19: [sdk__::schema::Field; 0] = [];
static F__20: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "kb_container_mark", optional: false, node: &S__Id }, sdk__::schema::Field { name: "tombstone", optional: false, node: &S__Id }];
static F__21: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__22: [&sdk__::schema::Node; 2] = [&S__CursorCreateResponse_MapCursor, &S__CursorCreateResponse_MapFailure];
static P__23: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__24: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__25: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__23) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__24) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__26: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "cursor", &B__25);
static F__27: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "cursor", optional: false, node: &S__Cursor }];
static F__28: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__29: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "backward", optional: false, node: &sdk__::schema::BOOL }, sdk__::schema::Field { name: "count", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "cursor", optional: false, node: &S__Cursor }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__30: [&sdk__::schema::Node; 2] = [&S__CursorDeleteResponse_MapIndex, &S__CursorDeleteResponse_MapFailure];
static P__31: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__32: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__33: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__31) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__32) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__34: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__33);
static F__35: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }];
static F__36: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__37: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "cursor", optional: false, node: &S__Cursor }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__38: [&sdk__::schema::Node; 2] = [&S__CursorDropResponse_Map, &S__CursorDropResponse_MapFailure];
static P__39: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__40: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__41: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__39) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__40) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__42: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__41);
static F__43: [sdk__::schema::Field; 0] = [];
static F__44: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__45: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 1048576 });
static F__46: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "cursor", optional: false, node: &S__Cursor }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "text", optional: false, node: &N__45 }];
static I__47: [&sdk__::schema::Node; 2] = [&S__CursorInsertResponse_MapIndex, &S__CursorInsertResponse_MapFailure];
static P__48: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__49: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__50: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__48) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__49) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__51: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__50);
static F__52: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }];
static F__53: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__54: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "cursor", optional: false, node: &S__Cursor }, sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__55: [&sdk__::schema::Node; 2] = [&S__CursorMoveResponse_MapIndex, &S__CursorMoveResponse_MapFailure];
static P__56: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__57: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__58: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__56) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__57) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__59: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__58);
static F__60: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }];
static F__61: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__62: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "cursor", optional: false, node: &S__Cursor }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__63: [&sdk__::schema::Node; 2] = [&S__CursorPositionResponse_MapIndex, &S__CursorPositionResponse_MapFailure];
static P__64: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__65: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__66: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__64) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__65) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__67: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__66);
static F__68: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }];
static F__69: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__70: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 65536 });
static F__71: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "key", optional: false, node: &N__70 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__72: [&sdk__::schema::Node; 2] = [&S__DeleteKeyResponse_MapOp, &S__DeleteKeyResponse_MapFailure];
static P__73: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__74: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__75: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__73) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__74) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__76: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__75);
static F__77: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "op", optional: false, node: &S__Id }];
static F__78: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__79: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "kind", optional: false, node: &S__Kind }, sdk__::schema::Field { name: "origin", optional: false, node: &S__Id }];
static F__80: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }];
static F__81: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__82: [&sdk__::schema::Node; 2] = [&S__ElementAtResponse_MapFailure, &S__ElementAtResponse_Map];
static P__83: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__84: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__85: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__83) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__84) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__86: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__85);
static F__87: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__88: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "element", optional: true, node: &S__Id }, sdk__::schema::Field { name: "payload", optional: true, node: &S__Id }];
static N__89: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 512 });
static F__90: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "code", optional: false, node: &S__FailureCode }, sdk__::schema::Field { name: "detail", optional: true, node: &N__89 }];
static N__91: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("failed"));
static N__92: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("not-found"));
static N__93: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("too-large"));
static N__94: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("not-joined"));
static N__95: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("out-of-range"));
static N__96: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("invalid-argument"));
static I__97: [&sdk__::schema::Node; 6] = [&N__91, &N__92, &N__93, &N__94, &N__95, &N__96];
static P__98: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__99: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__100: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static P__101: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(3);
static P__102: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(4);
static P__103: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(5);
static B__104: [sdk__::schema::Branch; 8] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("failed")), next: ::core::option::Option::Some(&P__98) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("not-found")), next: ::core::option::Option::Some(&P__99) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("too-large")), next: ::core::option::Option::Some(&P__100) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("not-joined")), next: ::core::option::Option::Some(&P__101) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("out-of-range")), next: ::core::option::Option::Some(&P__102) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("invalid-argument")), next: ::core::option::Option::Some(&P__103) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__105: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__104);
static F__106: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "frame", optional: false, node: &sdk__::schema::BSTR }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static F__107: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "ref", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__108: [&sdk__::schema::Node; 2] = [&S__InsertRefResponse_MapAtom, &S__InsertRefResponse_MapFailure];
static P__109: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__110: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__111: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__109) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__110) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__112: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "atom", &B__111);
static F__113: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "atom", optional: false, node: &S__Id }];
static F__114: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__115: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__116: [&sdk__::schema::Node; 2] = [&S__JoinSpaceResponse_Map, &S__JoinSpaceResponse_MapFailure];
static P__117: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__118: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__119: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__117) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__118) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__120: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__119);
static F__121: [sdk__::schema::Field; 0] = [];
static F__122: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__123: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "end", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "start", optional: false, node: &sdk__::schema::UINT32 }];
static I__124: [&sdk__::schema::Node; 2] = [&S__KbAddCommentResponse_MapTag, &S__KbAddCommentResponse_MapFailure];
static P__125: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__126: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__127: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__125) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__126) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__128: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__127);
static F__129: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "tag", optional: false, node: &S__Id }];
static F__130: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__131: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__132: [&sdk__::schema::Node; 2] = [&S__KbAppendBlockResponse_MapFocus, &S__KbAppendBlockResponse_MapFailure];
static P__133: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__134: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__135: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__133) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__134) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__136: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__135);
static F__137: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "focus", optional: false, node: &S__KbFocus }];
static F__138: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__139: [sdk__::schema::Field; 8] = [sdk__::schema::Field { name: "atom", optional: false, node: &S__Id }, sdk__::schema::Field { name: "conflicted", optional: false, node: &sdk__::schema::BOOL }, sdk__::schema::Field { name: "depth", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "origin", optional: false, node: &S__Id }, sdk__::schema::Field { name: "parent_obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "parent_origin", optional: false, node: &S__Id }, sdk__::schema::Field { name: "raw_idx", optional: false, node: &sdk__::schema::UINT32 }];
static F__140: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "text", optional: false, node: &sdk__::schema::TSTR }];
static F__141: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__142: [&sdk__::schema::Node; 2] = [&S__KbCommentsResponse_MapFailure, &S__KbCommentsResponse_MapThreads];
static P__143: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__144: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__145: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__143) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__144) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__146: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__145);
static F__147: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__148: sdk__::schema::Node = sdk__::schema::Node::List(&S__KbThread);
static F__149: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "threads", optional: false, node: &N__148 }];
static F__150: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "parent", optional: true, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__151: [&sdk__::schema::Node; 2] = [&S__KbCreatePageResponse_MapPage, &S__KbCreatePageResponse_MapFailure];
static P__152: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__153: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__154: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__152) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__153) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__155: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__154);
static F__156: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "page", optional: false, node: &S__Id }];
static F__157: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__158: sdk__::schema::Node = sdk__::schema::Node::List(&S__KbDagNode);
static N__159: sdk__::schema::Node = sdk__::schema::Node::List(&S__KbDagObject);
static F__160: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "nodes", optional: false, node: &N__158 }, sdk__::schema::Field { name: "objects", optional: false, node: &N__159 }, sdk__::schema::Field { name: "total", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "truncated", optional: false, node: &sdk__::schema::BOOL }];
static N__161: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 256 });
static N__162: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 16 });
static N__163: sdk__::schema::Node = sdk__::schema::Node::List(&sdk__::schema::UINT32);
static N__164: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 16 });
static N__165: sdk__::schema::Node = sdk__::schema::Node::List(&sdk__::schema::UINT32);
static F__166: [sdk__::schema::Field; 10] = [sdk__::schema::Field { name: "count", optional: true, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "id", optional: false, node: &S__Id }, sdk__::schema::Field { name: "label", optional: false, node: &N__161 }, sdk__::schema::Field { name: "layer", optional: false, node: &N__162 }, sdk__::schema::Field { name: "named", optional: false, node: &N__163 }, sdk__::schema::Field { name: "obj", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "op", optional: false, node: &N__164 }, sdk__::schema::Field { name: "opens", optional: true, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "pins", optional: false, node: &N__165 }, sdk__::schema::Field { name: "places", optional: true, node: &sdk__::schema::UINT32 }];
static N__167: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 256 });
static N__168: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 16 });
static F__169: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "label", optional: false, node: &N__167 }, sdk__::schema::Field { name: "layer", optional: false, node: &N__168 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }];
static F__170: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__171: [&sdk__::schema::Node; 2] = [&S__KbDeletePageResponse_Map, &S__KbDeletePageResponse_MapFailure];
static P__172: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__173: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__174: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__172) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__173) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__175: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__174);
static F__176: [sdk__::schema::Field; 0] = [];
static F__177: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__178: [sdk__::schema::Field; 5] = [sdk__::schema::Field { name: "dir", optional: false, node: &S__KbDropBlockRequest_Dir }, sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "src", optional: false, node: &S__Id }, sdk__::schema::Field { name: "target", optional: false, node: &S__Id }];
static N__179: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("top"));
static N__180: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("left"));
static N__181: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("right"));
static N__182: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("bottom"));
static I__183: [&sdk__::schema::Node; 4] = [&N__179, &N__180, &N__181, &N__182];
static P__184: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__185: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__186: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static P__187: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(3);
static B__188: [sdk__::schema::Branch; 6] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("top")), next: ::core::option::Option::Some(&P__184) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("left")), next: ::core::option::Option::Some(&P__185) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("right")), next: ::core::option::Option::Some(&P__186) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("bottom")), next: ::core::option::Option::Some(&P__187) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__189: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__188);
static I__190: [&sdk__::schema::Node; 2] = [&S__KbDropBlockResponse_Map, &S__KbDropBlockResponse_MapFailure];
static P__191: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__192: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__193: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__191) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__192) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__194: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__193);
static F__195: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "focus", optional: true, node: &S__KbFocus }];
static F__196: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__197: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "src", optional: false, node: &S__Id }];
static I__198: [&sdk__::schema::Node; 2] = [&S__KbDropToEndResponse_Map, &S__KbDropToEndResponse_MapFailure];
static P__199: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__200: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__201: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__199) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__200) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__202: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__201);
static F__203: [sdk__::schema::Field; 0] = [];
static F__204: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__205: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 1048576 });
static F__206: [sdk__::schema::Field; 5] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "inserted", optional: false, node: &N__205 }, sdk__::schema::Field { name: "pos", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "removed", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__207: [&sdk__::schema::Node; 2] = [&S__KbEditResponse_Map, &S__KbEditResponse_MapFailure];
static P__208: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__209: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__210: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__208) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__209) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__211: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__210);
static F__212: [sdk__::schema::Field; 0] = [];
static F__213: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static I__214: [&sdk__::schema::Node; 3] = [&S__KbEmbed_MapIndexKindPayload, &S__KbEmbed_Page, &S__KbEmbed_Table];
static P__215: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__216: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__217: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__218: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static P__219: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__220: [sdk__::schema::Branch; 8] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("chip")), next: ::core::option::Option::Some(&P__215) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("page")), next: ::core::option::Option::Some(&P__216) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("image")), next: ::core::option::Option::Some(&P__217) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("table")), next: ::core::option::Option::Some(&P__218) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("pending")), next: ::core::option::Option::Some(&P__219) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__221: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "kind", &B__220);
static F__222: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "kind", optional: false, node: &S__KbEmbed_MapIndexKindPayload_Kind }, sdk__::schema::Field { name: "payload", optional: false, node: &S__Id }];
static N__223: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("chip"));
static N__224: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("image"));
static N__225: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("pending"));
static I__226: [&sdk__::schema::Node; 3] = [&N__223, &N__224, &N__225];
static P__227: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__228: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__229: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static B__230: [sdk__::schema::Branch; 5] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("chip")), next: ::core::option::Option::Some(&P__227) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("image")), next: ::core::option::Option::Some(&P__228) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("pending")), next: ::core::option::Option::Some(&P__229) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__231: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__230);
static N__232: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("page"));
static F__233: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "kind", optional: false, node: &N__232 }, sdk__::schema::Field { name: "payload", optional: false, node: &S__Id }, sdk__::schema::Field { name: "title", optional: false, node: &sdk__::schema::TSTR }];
static N__234: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("table"));
static N__235: sdk__::schema::Node = sdk__::schema::Node::List(&S__KbCell);
static N__236: sdk__::schema::Node = sdk__::schema::Node::List(&N__235);
static F__237: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "kind", optional: false, node: &N__234 }, sdk__::schema::Field { name: "payload", optional: false, node: &S__Id }, sdk__::schema::Field { name: "rows", optional: false, node: &N__236 }];
static F__238: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "caret", optional: false, node: &sdk__::schema::UINT32 }];
static F__239: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "end", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "quote", optional: false, node: &sdk__::schema::TSTR }, sdk__::schema::Field { name: "start", optional: false, node: &sdk__::schema::UINT32 }];
static N__240: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 32 });
static F__241: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "act", optional: false, node: &N__240 }, sdk__::schema::Field { name: "after", optional: true, node: &S__Id }, sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__242: [&sdk__::schema::Node; 2] = [&S__KbInsertBlockResponse_MapFocus, &S__KbInsertBlockResponse_MapFailure];
static P__243: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__244: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__245: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__243) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__244) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__246: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__245);
static F__247: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "focus", optional: false, node: &S__KbFocus }];
static F__248: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__249: sdk__::schema::Node = sdk__::schema::Node::Bytes(sdk__::schema::Size { min: 1, max: 16777216 });
static F__250: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "bytes", optional: false, node: &N__249 }, sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__251: [&sdk__::schema::Node; 2] = [&S__KbInsertImageResponse_MapFailure, &S__KbInsertImageResponse_MapArtifact];
static P__252: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__253: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__254: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__252) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__253) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__255: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "artifact", &B__254);
static F__256: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__257: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "artifact", optional: false, node: &S__Id }];
static F__258: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "pos", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "target", optional: false, node: &S__Id }];
static I__259: [&sdk__::schema::Node; 2] = [&S__KbInsertPageLinkResponse_Map, &S__KbInsertPageLinkResponse_MapFailure];
static P__260: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__261: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__262: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__260) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__261) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__263: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__262);
static F__264: [sdk__::schema::Field; 0] = [];
static F__265: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__266: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "pos", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__267: [&sdk__::schema::Node; 2] = [&S__KbInsertTableResponse_Map, &S__KbInsertTableResponse_MapFailure];
static P__268: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__269: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__270: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__268) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__269) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__271: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__270);
static F__272: [sdk__::schema::Field; 0] = [];
static F__273: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__274: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__275: [&sdk__::schema::Node; 2] = [&S__KbJoinBlockResponse_Map, &S__KbJoinBlockResponse_MapFailure];
static P__276: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__277: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__278: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__276) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__277) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__279: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__278);
static F__280: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "focus", optional: true, node: &S__KbFocus }];
static F__281: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__282: sdk__::schema::Node = sdk__::schema::Node::List(&S__KbEmbed);
static N__283: sdk__::schema::Node = sdk__::schema::Node::List(&S__Span);
static F__284: [sdk__::schema::Field; 6] = [sdk__::schema::Field { name: "block", optional: false, node: &S__KbBlock }, sdk__::schema::Field { name: "embeds", optional: false, node: &N__282 }, sdk__::schema::Field { name: "kind", optional: false, node: &sdk__::schema::TSTR }, sdk__::schema::Field { name: "number", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "spans", optional: false, node: &N__283 }, sdk__::schema::Field { name: "text", optional: false, node: &sdk__::schema::TSTR }];
static F__285: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__286: [&sdk__::schema::Node; 2] = [&S__KbMakeHeadingResponse_Map, &S__KbMakeHeadingResponse_MapFailure];
static P__287: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__288: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__289: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__287) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__288) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__290: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__289);
static F__291: [sdk__::schema::Field; 0] = [];
static F__292: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__293: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "kind", optional: false, node: &S__KbMakeRegionRequest_Kind }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static N__294: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("eqblock"));
static N__295: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("codeblock"));
static I__296: [&sdk__::schema::Node; 2] = [&N__294, &N__295];
static P__297: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__298: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__299: [sdk__::schema::Branch; 4] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("eqblock")), next: ::core::option::Option::Some(&P__297) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("codeblock")), next: ::core::option::Option::Some(&P__298) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__300: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__299);
static I__301: [&sdk__::schema::Node; 2] = [&S__KbMakeRegionResponse_Map, &S__KbMakeRegionResponse_MapFailure];
static P__302: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__303: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__304: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__302) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__303) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__305: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__304);
static F__306: [sdk__::schema::Field; 0] = [];
static F__307: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__308: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 1024 });
static N__309: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 65536 });
static F__310: [sdk__::schema::Field; 6] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "end", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "kind", optional: false, node: &N__308 }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "start", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "value", optional: false, node: &N__309 }];
static I__311: [&sdk__::schema::Node; 2] = [&S__KbMarkResponse_Map, &S__KbMarkResponse_MapFailure];
static P__312: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__313: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__314: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__312) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__313) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__315: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__314);
static F__316: [sdk__::schema::Field; 0] = [];
static F__317: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__318: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "author", optional: false, node: &sdk__::schema::TSTR }, sdk__::schema::Field { name: "text", optional: false, node: &sdk__::schema::TSTR }];
static F__319: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "delta", optional: false, node: &sdk__::schema::INT32 }, sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__320: [&sdk__::schema::Node; 2] = [&S__KbMoveBlockResponse_Map, &S__KbMoveBlockResponse_MapFailure];
static P__321: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__322: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__323: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__321) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__322) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__324: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__323);
static F__325: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "focus", optional: true, node: &S__KbFocus }];
static F__326: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__327: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "target", optional: false, node: &S__Id }, sdk__::schema::Field { name: "zone", optional: false, node: &S__KbMovePageRequest_Zone }];
static N__328: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("into"));
static N__329: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("above"));
static N__330: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("below"));
static I__331: [&sdk__::schema::Node; 3] = [&N__328, &N__329, &N__330];
static P__332: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__333: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__334: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static B__335: [sdk__::schema::Branch; 5] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("into")), next: ::core::option::Option::Some(&P__332) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("above")), next: ::core::option::Option::Some(&P__333) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("below")), next: ::core::option::Option::Some(&P__334) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__336: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__335);
static I__337: [&sdk__::schema::Node; 2] = [&S__KbMovePageResponse_Map, &S__KbMovePageResponse_MapFailure];
static P__338: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__339: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__340: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__338) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__339) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__341: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__340);
static F__342: [sdk__::schema::Field; 0] = [];
static F__343: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static I__344: [&sdk__::schema::Node; 2] = [&S__KbNode_MapLeaf, &S__KbNode_MapChildrenContainer];
static P__345: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__346: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__347: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__345) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__346) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__348: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "children", &B__347);
static F__349: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "leaf", optional: false, node: &S__KbLeaf }];
static N__350: sdk__::schema::Node = sdk__::schema::Node::List(&S__KbNode);
static F__351: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "children", optional: false, node: &N__350 }, sdk__::schema::Field { name: "container", optional: false, node: &S__KbBlock }];
static F__352: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__353: [&sdk__::schema::Node; 2] = [&S__KbOpenPageResponse_Map, &S__KbOpenPageResponse_MapFailure];
static P__354: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__355: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__356: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__354) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__355) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__357: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__356);
static F__358: [sdk__::schema::Field; 0] = [];
static F__359: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__360: sdk__::schema::Node = sdk__::schema::Node::List(&sdk__::schema::TSTR);
static F__361: [sdk__::schema::Field; 11] = [sdk__::schema::Field { name: "atom", optional: true, node: &S__Id }, sdk__::schema::Field { name: "conflicted", optional: false, node: &sdk__::schema::BOOL }, sdk__::schema::Field { name: "depth", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "list_obj", optional: true, node: &S__Id }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "origin", optional: false, node: &S__Id }, sdk__::schema::Field { name: "orphan", optional: false, node: &sdk__::schema::BOOL }, sdk__::schema::Field { name: "parent", optional: true, node: &S__Id }, sdk__::schema::Field { name: "raw_idx", optional: true, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "title", optional: false, node: &sdk__::schema::TSTR }, sdk__::schema::Field { name: "title_conflict", optional: false, node: &N__360 }];
static F__362: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__363: [&sdk__::schema::Node; 2] = [&S__KbPageBlocksResponse_MapPage, &S__KbPageBlocksResponse_MapFailure];
static P__364: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__365: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__366: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__364) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__365) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__367: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__366);
static F__368: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "page", optional: false, node: &S__KbPageRender }];
static F__369: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__370: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "max_nodes", optional: true, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__371: [&sdk__::schema::Node; 2] = [&S__KbPageDagResponse_MapDag, &S__KbPageDagResponse_MapFailure];
static P__372: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__373: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__374: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__372) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__373) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__375: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "dag", &B__374);
static F__376: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "dag", optional: false, node: &S__KbDag }];
static F__377: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__378: sdk__::schema::Node = sdk__::schema::Node::List(&S__KbLeaf);
static N__379: sdk__::schema::Node = sdk__::schema::Node::List(&sdk__::schema::TSTR);
static N__380: sdk__::schema::Node = sdk__::schema::Node::List(&S__KbNode);
static F__381: [sdk__::schema::Field; 6] = [sdk__::schema::Field { name: "body_obj", optional: true, node: &S__Id }, sdk__::schema::Field { name: "body_origin", optional: true, node: &S__Id }, sdk__::schema::Field { name: "leaves", optional: false, node: &N__378 }, sdk__::schema::Field { name: "title", optional: false, node: &sdk__::schema::TSTR }, sdk__::schema::Field { name: "title_conflict", optional: false, node: &N__379 }, sdk__::schema::Field { name: "tree", optional: false, node: &N__380 }];
static F__382: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__383: [&sdk__::schema::Node; 2] = [&S__KbPageTreeResponse_MapPages, &S__KbPageTreeResponse_MapFailure];
static P__384: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__385: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__386: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__384) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__385) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__387: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__386);
static N__388: sdk__::schema::Node = sdk__::schema::Node::List(&S__KbPage);
static F__389: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "pages", optional: false, node: &N__388 }];
static F__390: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__391: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 1048576 });
static F__392: [sdk__::schema::Field; 5] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "caret", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "md", optional: false, node: &N__391 }, sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__393: [&sdk__::schema::Node; 2] = [&S__KbPasteMarkdownResponse_MapFocus, &S__KbPasteMarkdownResponse_MapFailure];
static P__394: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__395: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__396: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__394) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__395) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__397: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__396);
static F__398: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "focus", optional: false, node: &S__KbFocus }];
static F__399: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__400: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 64 });
static N__401: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 65536 });
static F__402: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "author", optional: true, node: &N__400 }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "tag", optional: false, node: &S__Id }, sdk__::schema::Field { name: "text", optional: false, node: &N__401 }];
static I__403: [&sdk__::schema::Node; 2] = [&S__KbReplyCommentResponse_Map, &S__KbReplyCommentResponse_MapFailure];
static P__404: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__405: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__406: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__404) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__405) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__407: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__406);
static F__408: [sdk__::schema::Field; 0] = [];
static F__409: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__410: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "tag", optional: false, node: &S__Id }];
static I__411: [&sdk__::schema::Node; 2] = [&S__KbResolveCommentResponse_Map, &S__KbResolveCommentResponse_MapFailure];
static P__412: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__413: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__414: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__412) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__413) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__415: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__414);
static F__416: [sdk__::schema::Field; 0] = [];
static F__417: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__418: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 256 });
static F__419: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "kind", optional: false, node: &N__418 }, sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__420: [&sdk__::schema::Node; 2] = [&S__KbSetBlockKindResponse_Map, &S__KbSetBlockKindResponse_MapFailure];
static P__421: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__422: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__423: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__421) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__422) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__424: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__423);
static F__425: [sdk__::schema::Field; 0] = [];
static F__426: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__427: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 4096 });
static F__428: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "title", optional: false, node: &N__427 }];
static I__429: [&sdk__::schema::Node; 2] = [&S__KbSetTitleResponse_Map, &S__KbSetTitleResponse_MapFailure];
static P__430: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__431: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__432: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__430) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__431) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__433: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__432);
static F__434: [sdk__::schema::Field; 0] = [];
static F__435: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__436: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "caret", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "page", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__437: [&sdk__::schema::Node; 2] = [&S__KbSplitBlockResponse_MapFocus, &S__KbSplitBlockResponse_MapFailure];
static P__438: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__439: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__440: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__438) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__439) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__441: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__440);
static F__442: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "focus", optional: false, node: &S__KbFocus }];
static F__443: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__444: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "table", optional: false, node: &S__Id }];
static I__445: [&sdk__::schema::Node; 2] = [&S__KbTableAddColResponse_Map, &S__KbTableAddColResponse_MapFailure];
static P__446: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__447: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__448: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__446) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__447) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__449: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__448);
static F__450: [sdk__::schema::Field; 0] = [];
static F__451: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__452: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "table", optional: false, node: &S__Id }];
static I__453: [&sdk__::schema::Node; 2] = [&S__KbTableAddRowResponse_Map, &S__KbTableAddRowResponse_MapFailure];
static P__454: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__455: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__456: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__454) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__455) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__457: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__456);
static F__458: [sdk__::schema::Field; 0] = [];
static F__459: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__460: sdk__::schema::Node = sdk__::schema::Node::List(&S__KbFragment);
static N__461: sdk__::schema::Node = sdk__::schema::Node::List(&S__KbMessage);
static F__462: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "fragments", optional: false, node: &N__460 }, sdk__::schema::Field { name: "messages", optional: false, node: &N__461 }, sdk__::schema::Field { name: "tag", optional: false, node: &S__Id }, sdk__::schema::Field { name: "thread_obj", optional: false, node: &S__Id }];
static N__463: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 1024 });
static F__464: [sdk__::schema::Field; 5] = [sdk__::schema::Field { name: "block", optional: false, node: &S__Id }, sdk__::schema::Field { name: "end", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "kind", optional: false, node: &N__463 }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "start", optional: false, node: &sdk__::schema::UINT32 }];
static I__465: [&sdk__::schema::Node; 2] = [&S__KbUnmarkResponse_Map, &S__KbUnmarkResponse_MapFailure];
static P__466: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__467: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__468: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__466) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__467) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__469: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__468);
static F__470: [sdk__::schema::Field; 0] = [];
static F__471: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__472: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__473: [&sdk__::schema::Node; 2] = [&S__KeysResponse_MapKeys, &S__KeysResponse_MapFailure];
static P__474: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__475: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__476: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__474) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__475) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__477: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__476);
static N__478: sdk__::schema::Node = sdk__::schema::Node::List(&sdk__::schema::TSTR);
static F__479: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "keys", optional: false, node: &N__478 }];
static F__480: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__481: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("kv"));
static N__482: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("seq"));
static I__483: [&sdk__::schema::Node; 2] = [&N__481, &N__482];
static P__484: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__485: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__486: [sdk__::schema::Branch; 4] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("kv")), next: ::core::option::Option::Some(&P__484) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("seq")), next: ::core::option::Option::Some(&P__485) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__487: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__486);
static F__488: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "origin", optional: false, node: &S__Id }];
static F__489: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__490: [&sdk__::schema::Node; 2] = [&S__KvObjectsResponse_MapFailure, &S__KvObjectsResponse_MapObjects];
static P__491: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__492: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__493: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__491) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__492) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__494: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__493);
static F__495: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__496: sdk__::schema::Node = sdk__::schema::Node::List(&S__KvObject);
static F__497: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "objects", optional: false, node: &N__496 }];
static I__498: [&sdk__::schema::Node; 3] = [&S__KvValue_MapRef, &S__KvValue_MapString, &S__KvValue_True];
static P__499: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__500: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__501: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__499) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__500) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__502: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "ref", &B__501);
static P__503: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static B__504: [sdk__::schema::Branch; 4] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__502) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Bool(true)), next: ::core::option::Option::Some(&P__503) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__505: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "deleted", &B__504);
static F__506: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "ref", optional: false, node: &S__Id }];
static F__507: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "string", optional: false, node: &sdk__::schema::TSTR }];
static N__508: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Bool(true));
static F__509: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "deleted", optional: false, node: &N__508 }];
static F__510: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__511: [&sdk__::schema::Node; 2] = [&S__LeaveSpaceResponse_Map, &S__LeaveSpaceResponse_MapFailure];
static P__512: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__513: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__514: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__512) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__513) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__515: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__514);
static F__516: [sdk__::schema::Field; 0] = [];
static F__517: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__518: [sdk__::schema::Field; 0] = [];
static N__519: sdk__::schema::Node = sdk__::schema::Node::List(&S__Space);
static N__520: sdk__::schema::Node = sdk__::schema::Node::List(&S__Space);
static F__521: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "joined", optional: false, node: &N__519 }, sdk__::schema::Field { name: "spaces", optional: false, node: &N__520 }];
static N__522: sdk__::schema::Node = sdk__::schema::Node::List(&sdk__::schema::TSTR);
static F__523: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "kind", optional: false, node: &sdk__::schema::TSTR }, sdk__::schema::Field { name: "values", optional: false, node: &N__522 }];
static N__524: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 1024 });
static N__525: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 65536 });
static F__526: [sdk__::schema::Field; 7] = [sdk__::schema::Field { name: "closed", optional: true, node: &sdk__::schema::BOOL }, sdk__::schema::Field { name: "end", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "kind", optional: false, node: &N__524 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "start", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "value", optional: false, node: &N__525 }];
static I__527: [&sdk__::schema::Node; 2] = [&S__MarkRangeResponse_MapOp, &S__MarkRangeResponse_MapFailure];
static P__528: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__529: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__530: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__528) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__529) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__531: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__530);
static F__532: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "op", optional: false, node: &S__Id }];
static F__533: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__534: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__535: [&sdk__::schema::Node; 2] = [&S__MarkedSpansResponse_MapSpans, &S__MarkedSpansResponse_MapFailure];
static P__536: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__537: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__538: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__536) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__537) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__539: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__538);
static N__540: sdk__::schema::Node = sdk__::schema::Node::List(&S__Span);
static F__541: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "spans", optional: false, node: &N__540 }];
static F__542: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__543: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "from", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "to_slot", optional: false, node: &sdk__::schema::UINT32 }];
static I__544: [&sdk__::schema::Node; 2] = [&S__MoveElementResponse_Map, &S__MoveElementResponse_MapFailure];
static P__545: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__546: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__547: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__545) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__546) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__548: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__547);
static F__549: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "op", optional: true, node: &S__Id }];
static F__550: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__551: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("failed"));
static N__552: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("online"));
static N__553: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("offline"));
static N__554: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("stopped"));
static N__555: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("unbound"));
static N__556: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("degraded"));
static N__557: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("starting"));
static N__558: sdk__::schema::Node = sdk__::schema::Node::Literal(sdk__::schema::Literal::Text("disconnected"));
static I__559: [&sdk__::schema::Node; 8] = [&N__551, &N__552, &N__553, &N__554, &N__555, &N__556, &N__557, &N__558];
static P__560: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__561: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__562: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(2);
static P__563: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(3);
static P__564: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(4);
static P__565: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(5);
static P__566: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(6);
static P__567: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(7);
static B__568: [sdk__::schema::Branch; 10] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("failed")), next: ::core::option::Option::Some(&P__560) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("online")), next: ::core::option::Option::Some(&P__561) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("offline")), next: ::core::option::Option::Some(&P__562) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("stopped")), next: ::core::option::Option::Some(&P__563) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("unbound")), next: ::core::option::Option::Some(&P__564) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("degraded")), next: ::core::option::Option::Some(&P__565) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("starting")), next: ::core::option::Option::Some(&P__566) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Literal(sdk__::schema::Literal::Text("disconnected")), next: ::core::option::Option::Some(&P__567) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::None }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__569: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::ScalarLiteral, "", &B__568);
static N__570: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 512 });
static F__571: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "detail", optional: true, node: &N__570 }, sdk__::schema::Field { name: "network", optional: false, node: &S__NetworkState }];
static F__572: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__573: [&sdk__::schema::Node; 2] = [&S__ObjectKindResponse_Map, &S__ObjectKindResponse_MapFailure];
static P__574: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__575: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__576: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__574) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__575) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__577: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__576);
static F__578: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "kind", optional: true, node: &S__Kind }];
static F__579: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__580: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "kind", optional: false, node: &S__Kind }, sdk__::schema::Field { name: "origin", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__581: [&sdk__::schema::Node; 2] = [&S__OpenObjectResponse_MapObj, &S__OpenObjectResponse_MapFailure];
static P__582: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__583: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__584: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__582) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__583) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__585: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__584);
static F__586: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }];
static F__587: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__588: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "placed_at", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__589: [&sdk__::schema::Node; 2] = [&S__PlaceResponse_MapOp, &S__PlaceResponse_MapFailure];
static P__590: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__591: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__592: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__590) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__591) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__593: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__592);
static F__594: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "op", optional: false, node: &S__Id }];
static F__595: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__596: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__597: [&sdk__::schema::Node; 2] = [&S__PlacementResponse_MapFailure, &S__PlacementResponse_MapPlacement];
static P__598: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__599: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__600: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__598) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__599) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__601: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__600);
static F__602: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__603: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "placement", optional: false, node: &S__Register }];
static F__604: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "element", optional: false, node: &S__Id }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__605: [&sdk__::schema::Node; 2] = [&S__PositionOfResponse_Map, &S__PositionOfResponse_MapFailure];
static P__606: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__607: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__608: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__606) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__607) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__609: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__608);
static F__610: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "index", optional: true, node: &sdk__::schema::UINT32 }];
static F__611: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__612: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__613: [&sdk__::schema::Node; 2] = [&S__PresenceResponse_MapPeers, &S__PresenceResponse_MapFailure];
static P__614: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__615: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__616: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__614) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__615) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__617: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__616);
static N__618: sdk__::schema::Node = sdk__::schema::Node::List(&sdk__::schema::TSTR);
static F__619: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "peers", optional: false, node: &N__618 }];
static F__620: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__621: sdk__::schema::Node = sdk__::schema::Node::Bytes(sdk__::schema::Size { min: 0, max: 16777216 });
static F__622: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "bytes", optional: false, node: &N__621 }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__623: [&sdk__::schema::Node; 2] = [&S__ProvideBytesResponse_MapFailure, &S__ProvideBytesResponse_MapArtifact];
static P__624: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__625: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__626: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__624) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__625) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__627: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "artifact", &B__626);
static F__628: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__629: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "artifact", optional: false, node: &S__Id }];
static N__630: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 65536 });
static F__631: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "key", optional: false, node: &N__630 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "value", optional: false, node: &S__PutValue }];
static I__632: [&sdk__::schema::Node; 2] = [&S__PutResponse_MapOp, &S__PutResponse_MapFailure];
static P__633: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__634: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__635: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__633) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__634) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__636: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__635);
static F__637: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "op", optional: false, node: &S__Id }];
static F__638: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static I__639: [&sdk__::schema::Node; 2] = [&S__PutValue_MapRef, &S__PutValue_MapString];
static P__640: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__641: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__642: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__640) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__641) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__643: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "ref", &B__642);
static F__644: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "ref", optional: false, node: &S__Id }];
static N__645: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 1048576 });
static F__646: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "string", optional: false, node: &N__645 }];
static N__647: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 0, max: 65536 });
static F__648: [sdk__::schema::Field; 3] = [sdk__::schema::Field { name: "key", optional: false, node: &N__647 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__649: [&sdk__::schema::Node; 2] = [&S__ReadKeyResponse_MapValues, &S__ReadKeyResponse_MapFailure];
static P__650: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__651: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__652: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__650) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__651) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__653: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__652);
static N__654: sdk__::schema::Node = sdk__::schema::Node::List(&S__KvValue);
static F__655: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "values", optional: false, node: &N__654 }];
static F__656: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__657: sdk__::schema::Node = sdk__::schema::Node::List(&S__Id);
static N__658: sdk__::schema::Node = sdk__::schema::Node::List(&S__Id);
static F__659: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "chain", optional: false, node: &N__657 }, sdk__::schema::Field { name: "conflicted", optional: false, node: &sdk__::schema::BOOL }, sdk__::schema::Field { name: "empty", optional: false, node: &sdk__::schema::BOOL }, sdk__::schema::Field { name: "heads", optional: false, node: &N__658 }];
static F__660: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "artifact", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__661: [&sdk__::schema::Node; 2] = [&S__ResolveArtifactResponse_MapFailure, &S__ResolveArtifactResponse_Map];
static P__662: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__663: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__664: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__662) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__663) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__665: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__664);
static F__666: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__667: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "artifact", optional: true, node: &sdk__::schema::BSTR }];
static F__668: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "artifact", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__669: [&sdk__::schema::Node; 2] = [&S__ResolveBytesResponse_Map, &S__ResolveBytesResponse_MapFailure];
static P__670: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__671: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__672: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__670) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__671) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__673: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__672);
static F__674: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "bytes", optional: true, node: &sdk__::schema::BSTR }];
static F__675: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__676: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "offline", optional: false, node: &sdk__::schema::BOOL }];
static F__677: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "offline", optional: false, node: &sdk__::schema::BOOL }];
static F__678: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__679: [&sdk__::schema::Node; 2] = [&S__SnapshotResponse_MapFailure, &S__SnapshotResponse_MapSnapshot];
static P__680: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static P__681: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static B__682: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__680) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__681) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__683: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__682);
static F__684: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__685: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "snapshot", optional: false, node: &sdk__::schema::BSTR }];
static F__686: [sdk__::schema::Field; 6] = [sdk__::schema::Field { name: "cursors", optional: false, node: &sdk__::schema::UINT64 }, sdk__::schema::Field { name: "dropped_frames", optional: false, node: &sdk__::schema::UINT64 }, sdk__::schema::Field { name: "last_dropped_bytes", optional: false, node: &sdk__::schema::UINT64 }, sdk__::schema::Field { name: "objects", optional: false, node: &sdk__::schema::UINT64 }, sdk__::schema::Field { name: "peers", optional: false, node: &sdk__::schema::UINT64 }, sdk__::schema::Field { name: "send_failures", optional: false, node: &sdk__::schema::UINT64 }];
static F__687: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static F__688: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__689: [&sdk__::schema::Node; 2] = [&S__SpaceStatusResponse_MapStatus, &S__SpaceStatusResponse_MapFailure];
static P__690: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__691: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__692: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__690) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__691) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__693: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__692);
static F__694: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "status", optional: false, node: &S__SpaceHealth }];
static F__695: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__696: sdk__::schema::Node = sdk__::schema::Node::List(&S__Mark);
static F__697: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "marks", optional: false, node: &N__696 }, sdk__::schema::Field { name: "text", optional: false, node: &sdk__::schema::TSTR }];
static F__698: [sdk__::schema::Field; 0] = [];
static N__699: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 512 });
static F__700: [sdk__::schema::Field; 6] = [sdk__::schema::Field { name: "detail", optional: true, node: &N__699 }, sdk__::schema::Field { name: "dropped_frames", optional: false, node: &sdk__::schema::UINT64 }, sdk__::schema::Field { name: "joined", optional: false, node: &sdk__::schema::UINT64 }, sdk__::schema::Field { name: "max_frame", optional: false, node: &sdk__::schema::UINT64 }, sdk__::schema::Field { name: "network", optional: false, node: &S__NetworkState }, sdk__::schema::Field { name: "send_failures", optional: false, node: &sdk__::schema::UINT64 }];
static N__701: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 1048576 });
static F__702: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "text", optional: false, node: &N__701 }];
static I__703: [&sdk__::schema::Node; 2] = [&S__TextInsertResponse_MapOp, &S__TextInsertResponse_MapFailure];
static P__704: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__705: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__706: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__704) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__705) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__707: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__706);
static F__708: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "op", optional: false, node: &S__Id }];
static F__709: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__710: [sdk__::schema::Field; 4] = [sdk__::schema::Field { name: "index", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "len", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__711: [&sdk__::schema::Node; 2] = [&S__TextRemoveResponse_Map, &S__TextRemoveResponse_MapFailure];
static P__712: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__713: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__714: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__712) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__713) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__715: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__714);
static F__716: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "op", optional: true, node: &S__Id }];
static F__717: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static F__718: [sdk__::schema::Field; 2] = [sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }];
static I__719: [&sdk__::schema::Node; 2] = [&S__TextResponse_MapText, &S__TextResponse_MapFailure];
static P__720: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__721: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__722: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__720) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__721) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__723: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__722);
static F__724: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "text", optional: false, node: &sdk__::schema::TSTR }];
static F__725: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
static N__726: sdk__::schema::Node = sdk__::schema::Node::Text(sdk__::schema::Size { min: 1, max: 1024 });
static F__727: [sdk__::schema::Field; 5] = [sdk__::schema::Field { name: "end", optional: false, node: &sdk__::schema::UINT32 }, sdk__::schema::Field { name: "kind", optional: false, node: &N__726 }, sdk__::schema::Field { name: "obj", optional: false, node: &S__Id }, sdk__::schema::Field { name: "space", optional: false, node: &S__Space }, sdk__::schema::Field { name: "start", optional: false, node: &sdk__::schema::UINT32 }];
static I__728: [&sdk__::schema::Node; 2] = [&S__UnmarkRangeResponse_MapOp, &S__UnmarkRangeResponse_MapFailure];
static P__729: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(0);
static P__730: sdk__::schema::Plan = sdk__::schema::Plan::Leaf(1);
static B__731: [sdk__::schema::Branch; 3] = [sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Absent, next: ::core::option::Option::Some(&P__729) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::Other, next: ::core::option::Option::Some(&P__730) }, sdk__::schema::Branch { outcome: sdk__::schema::Outcome::NotApplicable, next: ::core::option::Option::None }];
static P__732: sdk__::schema::Plan = sdk__::schema::Plan::Test(sdk__::schema::Test::FieldLiteral, "failure", &B__731);
static F__733: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "op", optional: false, node: &S__Id }];
static F__734: [sdk__::schema::Field; 1] = [sdk__::schema::Field { name: "failure", optional: false, node: &S__Failure }];
}
/// The C mirror of hashweb_module_types.h: its declarations, laid out as the C compiler lays them out.
#[rustfmt::skip]
pub mod C {
use ::logos_sdk as sdk__;
pub type logos_bstr_size_0_16777216_t = *const u8;
pub type logos_bstr_size_1_16777216_t = *const u8;
pub type logos_tstr_size_0_1048576_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_0_256_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_0_32_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_0_4096_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_0_64_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_0_65536_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_1_1024_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_1_1048576_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_1_16_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_1_512_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_1_64_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_1_65536_t = *const ::std::ffi::c_char;
pub type logos_tstr_size_2_4096_t = *const ::std::ffi::c_char;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Announce_presence_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Apply_frame_response_AR_Map_t {
    pub _empty: u8,
}
pub type logos_hashweb_Cursor_t = u64;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_delete_response_AR_Map_index_t {
    pub index: u32,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_drop_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_insert_response_AR_Map_index_t {
    pub index: u32,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_move_response_AR_Map_index_t {
    pub index: u32,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_position_response_AR_Map_index_t {
    pub index: u32,
}
pub type logos_hashweb_Failure_code_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Failure_code_CASE_Failed: logos_hashweb_Failure_code_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Failure_code_CASE_Invalid_argument: logos_hashweb_Failure_code_KIND_t = 1;
pub const LOGOS_ARM_hashweb_Failure_code_CASE_Not_found: logos_hashweb_Failure_code_KIND_t = 2;
pub const LOGOS_ARM_hashweb_Failure_code_CASE_Not_joined: logos_hashweb_Failure_code_KIND_t = 3;
pub const LOGOS_ARM_hashweb_Failure_code_CASE_Out_of_range: logos_hashweb_Failure_code_KIND_t = 4;
pub const LOGOS_ARM_hashweb_Failure_code_CASE_Too_large: logos_hashweb_Failure_code_KIND_t = 5;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Failure_code_t {
    pub kind: logos_hashweb_Failure_code_KIND_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Id_t {
    pub data: [u8; 32],
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Join_space_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_delete_page_response_AR_Map_t {
    pub _empty: u8,
}
pub type logos_hashweb_Kb_drop_block_request_Dir_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_drop_block_request_Dir_CASE_Bottom: logos_hashweb_Kb_drop_block_request_Dir_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_drop_block_request_Dir_CASE_Left: logos_hashweb_Kb_drop_block_request_Dir_KIND_t = 1;
pub const LOGOS_ARM_hashweb_Kb_drop_block_request_Dir_CASE_Right: logos_hashweb_Kb_drop_block_request_Dir_KIND_t = 2;
pub const LOGOS_ARM_hashweb_Kb_drop_block_request_Dir_CASE_Top: logos_hashweb_Kb_drop_block_request_Dir_KIND_t = 3;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_drop_block_request_Dir_t {
    pub kind: logos_hashweb_Kb_drop_block_request_Dir_KIND_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_drop_to_end_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_edit_response_AR_Map_t {
    pub _empty: u8,
}
pub type logos_hashweb_Kb_embed_AR_Map_index_kind_payload_Kind_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_embed_AR_Map_index_kind_payload_Kind_CASE_Chip: logos_hashweb_Kb_embed_AR_Map_index_kind_payload_Kind_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_embed_AR_Map_index_kind_payload_Kind_CASE_Image: logos_hashweb_Kb_embed_AR_Map_index_kind_payload_Kind_KIND_t = 1;
pub const LOGOS_ARM_hashweb_Kb_embed_AR_Map_index_kind_payload_Kind_CASE_Pending: logos_hashweb_Kb_embed_AR_Map_index_kind_payload_Kind_KIND_t = 2;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_embed_AR_Map_index_kind_payload_Kind_t {
    pub kind: logos_hashweb_Kb_embed_AR_Map_index_kind_payload_Kind_KIND_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_insert_page_link_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_insert_table_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_make_heading_response_AR_Map_t {
    pub _empty: u8,
}
pub type logos_hashweb_Kb_make_region_request_Kind_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_make_region_request_Kind_CASE_Codeblock: logos_hashweb_Kb_make_region_request_Kind_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_make_region_request_Kind_CASE_Eqblock: logos_hashweb_Kb_make_region_request_Kind_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_make_region_request_Kind_t {
    pub kind: logos_hashweb_Kb_make_region_request_Kind_KIND_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_make_region_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_mark_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_message_t {
    pub author: *const ::std::ffi::c_char,
    pub text: *const ::std::ffi::c_char,
}
pub type logos_hashweb_Kb_move_page_request_Zone_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_move_page_request_Zone_CASE_Above: logos_hashweb_Kb_move_page_request_Zone_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_move_page_request_Zone_CASE_Below: logos_hashweb_Kb_move_page_request_Zone_KIND_t = 1;
pub const LOGOS_ARM_hashweb_Kb_move_page_request_Zone_CASE_Into: logos_hashweb_Kb_move_page_request_Zone_KIND_t = 2;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_move_page_request_Zone_t {
    pub kind: logos_hashweb_Kb_move_page_request_Zone_KIND_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_move_page_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_open_page_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_reply_comment_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_resolve_comment_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_set_block_kind_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_set_title_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_table_add_col_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_table_add_row_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_unmark_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Keys_response_AR_Map_keys_t {
    pub keys: *const *const ::std::ffi::c_char,
    pub keys_count: usize,
}
pub type logos_hashweb_Kind_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kind_CASE_Kv: logos_hashweb_Kind_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kind_CASE_Seq: logos_hashweb_Kind_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kind_t {
    pub kind: logos_hashweb_Kind_KIND_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kv_value_AR_Map_string_t {
    pub string: *const ::std::ffi::c_char,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kv_value_AR_True_t {
    pub deleted: bool,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Leave_space_response_AR_Map_t {
    pub _empty: u8,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Mark_t {
    pub kind: *const ::std::ffi::c_char,
    pub values: *const *const ::std::ffi::c_char,
    pub values_count: usize,
}
pub type logos_hashweb_Network_state_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Network_state_CASE_Degraded: logos_hashweb_Network_state_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Network_state_CASE_Disconnected: logos_hashweb_Network_state_KIND_t = 1;
pub const LOGOS_ARM_hashweb_Network_state_CASE_Failed: logos_hashweb_Network_state_KIND_t = 2;
pub const LOGOS_ARM_hashweb_Network_state_CASE_Offline: logos_hashweb_Network_state_KIND_t = 3;
pub const LOGOS_ARM_hashweb_Network_state_CASE_Online: logos_hashweb_Network_state_KIND_t = 4;
pub const LOGOS_ARM_hashweb_Network_state_CASE_Starting: logos_hashweb_Network_state_KIND_t = 5;
pub const LOGOS_ARM_hashweb_Network_state_CASE_Stopped: logos_hashweb_Network_state_KIND_t = 6;
pub const LOGOS_ARM_hashweb_Network_state_CASE_Unbound: logos_hashweb_Network_state_KIND_t = 7;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Network_state_t {
    pub kind: logos_hashweb_Network_state_KIND_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Position_of_response_AR_Map_t {
    pub has_index: bool,
    pub index: u32,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Presence_response_AR_Map_peers_t {
    pub peers: *const *const ::std::ffi::c_char,
    pub peers_count: usize,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Put_value_AR_Map_string_t {
    pub string: logos_tstr_size_0_1048576_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Resolve_artifact_response_AR_Map_t {
    pub has_artifact: bool,
    pub artifact: *const u8,
    pub artifact_len: usize,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Resolve_bytes_response_AR_Map_t {
    pub has_bytes: bool,
    pub bytes: *const u8,
    pub bytes_len: usize,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Snapshot_response_AR_Map_snapshot_t {
    pub snapshot: *const u8,
    pub snapshot_len: usize,
}
pub type logos_hashweb_Space_t = logos_tstr_size_1_64_t;
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Space_health_t {
    pub cursors: u64,
    pub dropped_frames: u64,
    pub last_dropped_bytes: u64,
    pub objects: u64,
    pub peers: u64,
    pub send_failures: u64,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Text_response_AR_Map_text_t {
    pub text: *const ::std::ffi::c_char,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_create_response_AR_Map_cursor_t {
    pub cursor: logos_hashweb_Cursor_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Delete_key_response_AR_Map_op_t {
    pub op: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Element_at_response_AR_Map_t {
    pub has_element: bool,
    pub element: logos_hashweb_Id_t,
    pub has_payload: bool,
    pub payload: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Failure_t {
    pub code: logos_hashweb_Failure_code_t,
    pub has_detail: bool,
    pub detail: logos_tstr_size_1_512_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Frame_event_t {
    pub frame: *const u8,
    pub frame_len: usize,
    pub space: logos_hashweb_Space_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Insert_ref_response_AR_Map_atom_t {
    pub atom: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_add_comment_response_AR_Map_tag_t {
    pub tag: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_block_t {
    pub atom: logos_hashweb_Id_t,
    pub conflicted: bool,
    pub depth: u32,
    pub obj: logos_hashweb_Id_t,
    pub origin: logos_hashweb_Id_t,
    pub parent_obj: logos_hashweb_Id_t,
    pub parent_origin: logos_hashweb_Id_t,
    pub raw_idx: u32,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_cell_t {
    pub obj: logos_hashweb_Id_t,
    pub text: *const ::std::ffi::c_char,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_create_page_response_AR_Map_page_t {
    pub page: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_dag_node_t {
    pub has_count: bool,
    pub count: u32,
    pub id: logos_hashweb_Id_t,
    pub label: logos_tstr_size_0_256_t,
    pub layer: logos_tstr_size_1_16_t,
    pub named: *const u32,
    pub named_count: usize,
    pub obj: u32,
    pub op: logos_tstr_size_1_16_t,
    pub has_opens: bool,
    pub opens: u32,
    pub pins: *const u32,
    pub pins_count: usize,
    pub has_places: bool,
    pub places: u32,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_dag_object_t {
    pub label: logos_tstr_size_0_256_t,
    pub layer: logos_tstr_size_1_16_t,
    pub obj: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_embed_AR_Map_index_kind_payload_t {
    pub index: u32,
    pub kind: logos_hashweb_Kb_embed_AR_Map_index_kind_payload_Kind_t,
    pub payload: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_embed_AR_Page_t {
    pub index: u32,
    pub kind: *const ::std::ffi::c_char,
    pub payload: logos_hashweb_Id_t,
    pub title: *const ::std::ffi::c_char,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_focus_t {
    pub block: logos_hashweb_Id_t,
    pub caret: u32,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_fragment_t {
    pub end: u32,
    pub obj: logos_hashweb_Id_t,
    pub quote: *const ::std::ffi::c_char,
    pub start: u32,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_insert_image_response_AR_Map_artifact_t {
    pub artifact: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_page_t {
    pub has_atom: bool,
    pub atom: logos_hashweb_Id_t,
    pub conflicted: bool,
    pub depth: u32,
    pub has_list_obj: bool,
    pub list_obj: logos_hashweb_Id_t,
    pub obj: logos_hashweb_Id_t,
    pub origin: logos_hashweb_Id_t,
    pub orphan: bool,
    pub has_parent: bool,
    pub parent: logos_hashweb_Id_t,
    pub has_raw_idx: bool,
    pub raw_idx: u32,
    pub title: *const ::std::ffi::c_char,
    pub title_conflict: *const *const ::std::ffi::c_char,
    pub title_conflict_count: usize,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kv_object_t {
    pub obj: logos_hashweb_Id_t,
    pub origin: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kv_value_AR_Map_ref_t {
    pub r#ref: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Mark_range_response_AR_Map_op_t {
    pub op: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Move_element_response_AR_Map_t {
    pub has_op: bool,
    pub op: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Network_state_changed_event_t {
    pub has_detail: bool,
    pub detail: logos_tstr_size_1_512_t,
    pub network: logos_hashweb_Network_state_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Object_kind_response_AR_Map_t {
    pub has_kind: bool,
    pub kind: logos_hashweb_Kind_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Open_object_response_AR_Map_obj_t {
    pub obj: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Place_response_AR_Map_op_t {
    pub op: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Provide_bytes_response_AR_Map_artifact_t {
    pub artifact: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Put_response_AR_Map_op_t {
    pub op: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Put_value_AR_Map_ref_t {
    pub r#ref: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Register_t {
    pub chain: *const logos_hashweb_Id_t,
    pub chain_count: usize,
    pub conflicted: bool,
    pub empty: bool,
    pub heads: *const logos_hashweb_Id_t,
    pub heads_count: usize,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Space_joined_event_t {
    pub space: logos_hashweb_Space_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Space_status_response_AR_Map_status_t {
    pub status: logos_hashweb_Space_health_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Span_t {
    pub marks: *const logos_hashweb_Mark_t,
    pub marks_count: usize,
    pub text: *const ::std::ffi::c_char,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Text_insert_response_AR_Map_op_t {
    pub op: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Text_remove_response_AR_Map_t {
    pub has_op: bool,
    pub op: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Unmark_range_response_AR_Map_op_t {
    pub op: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Announce_presence_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Apply_frame_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_create_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_delete_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_drop_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_insert_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_move_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_position_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Delete_key_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Element_at_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Insert_ref_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Join_space_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_add_comment_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_append_block_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_append_block_response_AR_Map_focus_t {
    pub focus: logos_hashweb_Kb_focus_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_comments_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_create_page_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_dag_t {
    pub nodes: *const logos_hashweb_Kb_dag_node_t,
    pub nodes_count: usize,
    pub objects: *const logos_hashweb_Kb_dag_object_t,
    pub objects_count: usize,
    pub total: u32,
    pub truncated: bool,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_delete_page_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_drop_block_response_AR_Map_t {
    pub has_focus: bool,
    pub focus: logos_hashweb_Kb_focus_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_drop_block_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_drop_to_end_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_edit_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_embed_AR_Table_Rows_LI_t {
    pub items: *const logos_hashweb_Kb_cell_t,
    pub count: usize,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_insert_block_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_insert_block_response_AR_Map_focus_t {
    pub focus: logos_hashweb_Kb_focus_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_insert_image_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_insert_page_link_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_insert_table_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_join_block_response_AR_Map_t {
    pub has_focus: bool,
    pub focus: logos_hashweb_Kb_focus_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_join_block_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_make_heading_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_make_region_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_mark_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_move_block_response_AR_Map_t {
    pub has_focus: bool,
    pub focus: logos_hashweb_Kb_focus_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_move_block_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_move_page_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_node_AR_Map_children_container_t {
    pub children: *const logos_hashweb_Kb_node_t,
    pub children_count: usize,
    pub container: logos_hashweb_Kb_block_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_open_page_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_page_blocks_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_page_dag_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_page_tree_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_page_tree_response_AR_Map_pages_t {
    pub pages: *const logos_hashweb_Kb_page_t,
    pub pages_count: usize,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_paste_markdown_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_paste_markdown_response_AR_Map_focus_t {
    pub focus: logos_hashweb_Kb_focus_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_reply_comment_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_resolve_comment_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_set_block_kind_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_set_title_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_split_block_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_split_block_response_AR_Map_focus_t {
    pub focus: logos_hashweb_Kb_focus_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_table_add_col_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_table_add_row_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_thread_t {
    pub fragments: *const logos_hashweb_Kb_fragment_t,
    pub fragments_count: usize,
    pub messages: *const logos_hashweb_Kb_message_t,
    pub messages_count: usize,
    pub tag: logos_hashweb_Id_t,
    pub thread_obj: logos_hashweb_Id_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_unmark_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Keys_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kv_objects_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kv_objects_response_AR_Map_objects_t {
    pub objects: *const logos_hashweb_Kv_object_t,
    pub objects_count: usize,
}
pub type logos_hashweb_Kv_value_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kv_value_CASE_Map_ref: logos_hashweb_Kv_value_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kv_value_CASE_Map_string: logos_hashweb_Kv_value_KIND_t = 1;
pub const LOGOS_ARM_hashweb_Kv_value_CASE_True: logos_hashweb_Kv_value_KIND_t = 2;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kv_value_t_value {
    pub arm_Map_ref: logos_hashweb_Kv_value_AR_Map_ref_t,
    pub arm_Map_string: logos_hashweb_Kv_value_AR_Map_string_t,
    pub arm_True: logos_hashweb_Kv_value_AR_True_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kv_value_t {
    pub kind: logos_hashweb_Kv_value_KIND_t,
    pub value: logos_hashweb_Kv_value_t_value,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Leave_space_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Mark_range_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Marked_spans_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Marked_spans_response_AR_Map_spans_t {
    pub spans: *const logos_hashweb_Span_t,
    pub spans_count: usize,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Move_element_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Object_kind_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Open_object_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Place_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Placement_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Placement_response_AR_Map_placement_t {
    pub placement: logos_hashweb_Register_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Position_of_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Presence_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Provide_bytes_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Put_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
pub type logos_hashweb_Put_value_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Put_value_CASE_Map_ref: logos_hashweb_Put_value_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Put_value_CASE_Map_string: logos_hashweb_Put_value_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Put_value_t_value {
    pub arm_Map_ref: logos_hashweb_Put_value_AR_Map_ref_t,
    pub arm_Map_string: logos_hashweb_Put_value_AR_Map_string_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Put_value_t {
    pub kind: logos_hashweb_Put_value_KIND_t,
    pub value: logos_hashweb_Put_value_t_value,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Read_key_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Resolve_artifact_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Resolve_bytes_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Snapshot_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Space_status_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Text_insert_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Text_remove_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Text_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Unmark_range_response_AR_Map_failure_t {
    pub failure: logos_hashweb_Failure_t,
}
pub type logos_hashweb_Announce_presence_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Announce_presence_response_CASE_Map: logos_hashweb_Announce_presence_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Announce_presence_response_CASE_Map_failure: logos_hashweb_Announce_presence_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Announce_presence_response_t_value {
    pub arm_Map: logos_hashweb_Announce_presence_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Announce_presence_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Announce_presence_response_t {
    pub kind: logos_hashweb_Announce_presence_response_KIND_t,
    pub value: logos_hashweb_Announce_presence_response_t_value,
}
pub type logos_hashweb_Apply_frame_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Apply_frame_response_CASE_Map: logos_hashweb_Apply_frame_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Apply_frame_response_CASE_Map_failure: logos_hashweb_Apply_frame_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Apply_frame_response_t_value {
    pub arm_Map: logos_hashweb_Apply_frame_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Apply_frame_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Apply_frame_response_t {
    pub kind: logos_hashweb_Apply_frame_response_KIND_t,
    pub value: logos_hashweb_Apply_frame_response_t_value,
}
pub type logos_hashweb_Cursor_create_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Cursor_create_response_CASE_Map_cursor: logos_hashweb_Cursor_create_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Cursor_create_response_CASE_Map_failure: logos_hashweb_Cursor_create_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Cursor_create_response_t_value {
    pub arm_Map_cursor: logos_hashweb_Cursor_create_response_AR_Map_cursor_t,
    pub arm_Map_failure: logos_hashweb_Cursor_create_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_create_response_t {
    pub kind: logos_hashweb_Cursor_create_response_KIND_t,
    pub value: logos_hashweb_Cursor_create_response_t_value,
}
pub type logos_hashweb_Cursor_delete_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Cursor_delete_response_CASE_Map_failure: logos_hashweb_Cursor_delete_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Cursor_delete_response_CASE_Map_index: logos_hashweb_Cursor_delete_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Cursor_delete_response_t_value {
    pub arm_Map_failure: logos_hashweb_Cursor_delete_response_AR_Map_failure_t,
    pub arm_Map_index: logos_hashweb_Cursor_delete_response_AR_Map_index_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_delete_response_t {
    pub kind: logos_hashweb_Cursor_delete_response_KIND_t,
    pub value: logos_hashweb_Cursor_delete_response_t_value,
}
pub type logos_hashweb_Cursor_drop_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Cursor_drop_response_CASE_Map: logos_hashweb_Cursor_drop_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Cursor_drop_response_CASE_Map_failure: logos_hashweb_Cursor_drop_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Cursor_drop_response_t_value {
    pub arm_Map: logos_hashweb_Cursor_drop_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Cursor_drop_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_drop_response_t {
    pub kind: logos_hashweb_Cursor_drop_response_KIND_t,
    pub value: logos_hashweb_Cursor_drop_response_t_value,
}
pub type logos_hashweb_Cursor_insert_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Cursor_insert_response_CASE_Map_failure: logos_hashweb_Cursor_insert_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Cursor_insert_response_CASE_Map_index: logos_hashweb_Cursor_insert_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Cursor_insert_response_t_value {
    pub arm_Map_failure: logos_hashweb_Cursor_insert_response_AR_Map_failure_t,
    pub arm_Map_index: logos_hashweb_Cursor_insert_response_AR_Map_index_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_insert_response_t {
    pub kind: logos_hashweb_Cursor_insert_response_KIND_t,
    pub value: logos_hashweb_Cursor_insert_response_t_value,
}
pub type logos_hashweb_Cursor_move_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Cursor_move_response_CASE_Map_failure: logos_hashweb_Cursor_move_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Cursor_move_response_CASE_Map_index: logos_hashweb_Cursor_move_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Cursor_move_response_t_value {
    pub arm_Map_failure: logos_hashweb_Cursor_move_response_AR_Map_failure_t,
    pub arm_Map_index: logos_hashweb_Cursor_move_response_AR_Map_index_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_move_response_t {
    pub kind: logos_hashweb_Cursor_move_response_KIND_t,
    pub value: logos_hashweb_Cursor_move_response_t_value,
}
pub type logos_hashweb_Cursor_position_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Cursor_position_response_CASE_Map_failure: logos_hashweb_Cursor_position_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Cursor_position_response_CASE_Map_index: logos_hashweb_Cursor_position_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Cursor_position_response_t_value {
    pub arm_Map_failure: logos_hashweb_Cursor_position_response_AR_Map_failure_t,
    pub arm_Map_index: logos_hashweb_Cursor_position_response_AR_Map_index_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Cursor_position_response_t {
    pub kind: logos_hashweb_Cursor_position_response_KIND_t,
    pub value: logos_hashweb_Cursor_position_response_t_value,
}
pub type logos_hashweb_Delete_key_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Delete_key_response_CASE_Map_failure: logos_hashweb_Delete_key_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Delete_key_response_CASE_Map_op: logos_hashweb_Delete_key_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Delete_key_response_t_value {
    pub arm_Map_failure: logos_hashweb_Delete_key_response_AR_Map_failure_t,
    pub arm_Map_op: logos_hashweb_Delete_key_response_AR_Map_op_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Delete_key_response_t {
    pub kind: logos_hashweb_Delete_key_response_KIND_t,
    pub value: logos_hashweb_Delete_key_response_t_value,
}
pub type logos_hashweb_Element_at_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Element_at_response_CASE_Map: logos_hashweb_Element_at_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Element_at_response_CASE_Map_failure: logos_hashweb_Element_at_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Element_at_response_t_value {
    pub arm_Map: logos_hashweb_Element_at_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Element_at_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Element_at_response_t {
    pub kind: logos_hashweb_Element_at_response_KIND_t,
    pub value: logos_hashweb_Element_at_response_t_value,
}
pub type logos_hashweb_Insert_ref_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Insert_ref_response_CASE_Map_atom: logos_hashweb_Insert_ref_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Insert_ref_response_CASE_Map_failure: logos_hashweb_Insert_ref_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Insert_ref_response_t_value {
    pub arm_Map_atom: logos_hashweb_Insert_ref_response_AR_Map_atom_t,
    pub arm_Map_failure: logos_hashweb_Insert_ref_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Insert_ref_response_t {
    pub kind: logos_hashweb_Insert_ref_response_KIND_t,
    pub value: logos_hashweb_Insert_ref_response_t_value,
}
pub type logos_hashweb_Join_space_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Join_space_response_CASE_Map: logos_hashweb_Join_space_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Join_space_response_CASE_Map_failure: logos_hashweb_Join_space_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Join_space_response_t_value {
    pub arm_Map: logos_hashweb_Join_space_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Join_space_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Join_space_response_t {
    pub kind: logos_hashweb_Join_space_response_KIND_t,
    pub value: logos_hashweb_Join_space_response_t_value,
}
pub type logos_hashweb_Kb_add_comment_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_add_comment_response_CASE_Map_failure: logos_hashweb_Kb_add_comment_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_add_comment_response_CASE_Map_tag: logos_hashweb_Kb_add_comment_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_add_comment_response_t_value {
    pub arm_Map_failure: logos_hashweb_Kb_add_comment_response_AR_Map_failure_t,
    pub arm_Map_tag: logos_hashweb_Kb_add_comment_response_AR_Map_tag_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_add_comment_response_t {
    pub kind: logos_hashweb_Kb_add_comment_response_KIND_t,
    pub value: logos_hashweb_Kb_add_comment_response_t_value,
}
pub type logos_hashweb_Kb_append_block_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_append_block_response_CASE_Map_failure: logos_hashweb_Kb_append_block_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_append_block_response_CASE_Map_focus: logos_hashweb_Kb_append_block_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_append_block_response_t_value {
    pub arm_Map_failure: logos_hashweb_Kb_append_block_response_AR_Map_failure_t,
    pub arm_Map_focus: logos_hashweb_Kb_append_block_response_AR_Map_focus_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_append_block_response_t {
    pub kind: logos_hashweb_Kb_append_block_response_KIND_t,
    pub value: logos_hashweb_Kb_append_block_response_t_value,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_comments_response_AR_Map_threads_t {
    pub threads: *const logos_hashweb_Kb_thread_t,
    pub threads_count: usize,
}
pub type logos_hashweb_Kb_create_page_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_create_page_response_CASE_Map_failure: logos_hashweb_Kb_create_page_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_create_page_response_CASE_Map_page: logos_hashweb_Kb_create_page_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_create_page_response_t_value {
    pub arm_Map_failure: logos_hashweb_Kb_create_page_response_AR_Map_failure_t,
    pub arm_Map_page: logos_hashweb_Kb_create_page_response_AR_Map_page_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_create_page_response_t {
    pub kind: logos_hashweb_Kb_create_page_response_KIND_t,
    pub value: logos_hashweb_Kb_create_page_response_t_value,
}
pub type logos_hashweb_Kb_delete_page_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_delete_page_response_CASE_Map: logos_hashweb_Kb_delete_page_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_delete_page_response_CASE_Map_failure: logos_hashweb_Kb_delete_page_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_delete_page_response_t_value {
    pub arm_Map: logos_hashweb_Kb_delete_page_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_delete_page_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_delete_page_response_t {
    pub kind: logos_hashweb_Kb_delete_page_response_KIND_t,
    pub value: logos_hashweb_Kb_delete_page_response_t_value,
}
pub type logos_hashweb_Kb_drop_block_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_drop_block_response_CASE_Map: logos_hashweb_Kb_drop_block_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_drop_block_response_CASE_Map_failure: logos_hashweb_Kb_drop_block_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_drop_block_response_t_value {
    pub arm_Map: logos_hashweb_Kb_drop_block_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_drop_block_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_drop_block_response_t {
    pub kind: logos_hashweb_Kb_drop_block_response_KIND_t,
    pub value: logos_hashweb_Kb_drop_block_response_t_value,
}
pub type logos_hashweb_Kb_drop_to_end_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_drop_to_end_response_CASE_Map: logos_hashweb_Kb_drop_to_end_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_drop_to_end_response_CASE_Map_failure: logos_hashweb_Kb_drop_to_end_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_drop_to_end_response_t_value {
    pub arm_Map: logos_hashweb_Kb_drop_to_end_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_drop_to_end_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_drop_to_end_response_t {
    pub kind: logos_hashweb_Kb_drop_to_end_response_KIND_t,
    pub value: logos_hashweb_Kb_drop_to_end_response_t_value,
}
pub type logos_hashweb_Kb_edit_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_edit_response_CASE_Map: logos_hashweb_Kb_edit_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_edit_response_CASE_Map_failure: logos_hashweb_Kb_edit_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_edit_response_t_value {
    pub arm_Map: logos_hashweb_Kb_edit_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_edit_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_edit_response_t {
    pub kind: logos_hashweb_Kb_edit_response_KIND_t,
    pub value: logos_hashweb_Kb_edit_response_t_value,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_embed_AR_Table_t {
    pub index: u32,
    pub kind: *const ::std::ffi::c_char,
    pub payload: logos_hashweb_Id_t,
    pub rows: *const logos_hashweb_Kb_embed_AR_Table_Rows_LI_t,
    pub rows_count: usize,
}
pub type logos_hashweb_Kb_insert_block_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_insert_block_response_CASE_Map_failure: logos_hashweb_Kb_insert_block_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_insert_block_response_CASE_Map_focus: logos_hashweb_Kb_insert_block_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_insert_block_response_t_value {
    pub arm_Map_failure: logos_hashweb_Kb_insert_block_response_AR_Map_failure_t,
    pub arm_Map_focus: logos_hashweb_Kb_insert_block_response_AR_Map_focus_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_insert_block_response_t {
    pub kind: logos_hashweb_Kb_insert_block_response_KIND_t,
    pub value: logos_hashweb_Kb_insert_block_response_t_value,
}
pub type logos_hashweb_Kb_insert_image_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_insert_image_response_CASE_Map_artifact: logos_hashweb_Kb_insert_image_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_insert_image_response_CASE_Map_failure: logos_hashweb_Kb_insert_image_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_insert_image_response_t_value {
    pub arm_Map_artifact: logos_hashweb_Kb_insert_image_response_AR_Map_artifact_t,
    pub arm_Map_failure: logos_hashweb_Kb_insert_image_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_insert_image_response_t {
    pub kind: logos_hashweb_Kb_insert_image_response_KIND_t,
    pub value: logos_hashweb_Kb_insert_image_response_t_value,
}
pub type logos_hashweb_Kb_insert_page_link_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_insert_page_link_response_CASE_Map: logos_hashweb_Kb_insert_page_link_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_insert_page_link_response_CASE_Map_failure: logos_hashweb_Kb_insert_page_link_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_insert_page_link_response_t_value {
    pub arm_Map: logos_hashweb_Kb_insert_page_link_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_insert_page_link_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_insert_page_link_response_t {
    pub kind: logos_hashweb_Kb_insert_page_link_response_KIND_t,
    pub value: logos_hashweb_Kb_insert_page_link_response_t_value,
}
pub type logos_hashweb_Kb_insert_table_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_insert_table_response_CASE_Map: logos_hashweb_Kb_insert_table_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_insert_table_response_CASE_Map_failure: logos_hashweb_Kb_insert_table_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_insert_table_response_t_value {
    pub arm_Map: logos_hashweb_Kb_insert_table_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_insert_table_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_insert_table_response_t {
    pub kind: logos_hashweb_Kb_insert_table_response_KIND_t,
    pub value: logos_hashweb_Kb_insert_table_response_t_value,
}
pub type logos_hashweb_Kb_join_block_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_join_block_response_CASE_Map: logos_hashweb_Kb_join_block_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_join_block_response_CASE_Map_failure: logos_hashweb_Kb_join_block_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_join_block_response_t_value {
    pub arm_Map: logos_hashweb_Kb_join_block_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_join_block_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_join_block_response_t {
    pub kind: logos_hashweb_Kb_join_block_response_KIND_t,
    pub value: logos_hashweb_Kb_join_block_response_t_value,
}
pub type logos_hashweb_Kb_make_heading_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_make_heading_response_CASE_Map: logos_hashweb_Kb_make_heading_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_make_heading_response_CASE_Map_failure: logos_hashweb_Kb_make_heading_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_make_heading_response_t_value {
    pub arm_Map: logos_hashweb_Kb_make_heading_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_make_heading_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_make_heading_response_t {
    pub kind: logos_hashweb_Kb_make_heading_response_KIND_t,
    pub value: logos_hashweb_Kb_make_heading_response_t_value,
}
pub type logos_hashweb_Kb_make_region_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_make_region_response_CASE_Map: logos_hashweb_Kb_make_region_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_make_region_response_CASE_Map_failure: logos_hashweb_Kb_make_region_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_make_region_response_t_value {
    pub arm_Map: logos_hashweb_Kb_make_region_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_make_region_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_make_region_response_t {
    pub kind: logos_hashweb_Kb_make_region_response_KIND_t,
    pub value: logos_hashweb_Kb_make_region_response_t_value,
}
pub type logos_hashweb_Kb_mark_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_mark_response_CASE_Map: logos_hashweb_Kb_mark_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_mark_response_CASE_Map_failure: logos_hashweb_Kb_mark_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_mark_response_t_value {
    pub arm_Map: logos_hashweb_Kb_mark_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_mark_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_mark_response_t {
    pub kind: logos_hashweb_Kb_mark_response_KIND_t,
    pub value: logos_hashweb_Kb_mark_response_t_value,
}
pub type logos_hashweb_Kb_move_block_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_move_block_response_CASE_Map: logos_hashweb_Kb_move_block_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_move_block_response_CASE_Map_failure: logos_hashweb_Kb_move_block_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_move_block_response_t_value {
    pub arm_Map: logos_hashweb_Kb_move_block_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_move_block_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_move_block_response_t {
    pub kind: logos_hashweb_Kb_move_block_response_KIND_t,
    pub value: logos_hashweb_Kb_move_block_response_t_value,
}
pub type logos_hashweb_Kb_move_page_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_move_page_response_CASE_Map: logos_hashweb_Kb_move_page_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_move_page_response_CASE_Map_failure: logos_hashweb_Kb_move_page_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_move_page_response_t_value {
    pub arm_Map: logos_hashweb_Kb_move_page_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_move_page_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_move_page_response_t {
    pub kind: logos_hashweb_Kb_move_page_response_KIND_t,
    pub value: logos_hashweb_Kb_move_page_response_t_value,
}
pub type logos_hashweb_Kb_open_page_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_open_page_response_CASE_Map: logos_hashweb_Kb_open_page_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_open_page_response_CASE_Map_failure: logos_hashweb_Kb_open_page_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_open_page_response_t_value {
    pub arm_Map: logos_hashweb_Kb_open_page_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_open_page_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_open_page_response_t {
    pub kind: logos_hashweb_Kb_open_page_response_KIND_t,
    pub value: logos_hashweb_Kb_open_page_response_t_value,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_page_dag_response_AR_Map_dag_t {
    pub dag: logos_hashweb_Kb_dag_t,
}
pub type logos_hashweb_Kb_page_tree_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_page_tree_response_CASE_Map_failure: logos_hashweb_Kb_page_tree_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_page_tree_response_CASE_Map_pages: logos_hashweb_Kb_page_tree_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_page_tree_response_t_value {
    pub arm_Map_failure: logos_hashweb_Kb_page_tree_response_AR_Map_failure_t,
    pub arm_Map_pages: logos_hashweb_Kb_page_tree_response_AR_Map_pages_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_page_tree_response_t {
    pub kind: logos_hashweb_Kb_page_tree_response_KIND_t,
    pub value: logos_hashweb_Kb_page_tree_response_t_value,
}
pub type logos_hashweb_Kb_paste_markdown_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_paste_markdown_response_CASE_Map_failure: logos_hashweb_Kb_paste_markdown_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_paste_markdown_response_CASE_Map_focus: logos_hashweb_Kb_paste_markdown_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_paste_markdown_response_t_value {
    pub arm_Map_failure: logos_hashweb_Kb_paste_markdown_response_AR_Map_failure_t,
    pub arm_Map_focus: logos_hashweb_Kb_paste_markdown_response_AR_Map_focus_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_paste_markdown_response_t {
    pub kind: logos_hashweb_Kb_paste_markdown_response_KIND_t,
    pub value: logos_hashweb_Kb_paste_markdown_response_t_value,
}
pub type logos_hashweb_Kb_reply_comment_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_reply_comment_response_CASE_Map: logos_hashweb_Kb_reply_comment_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_reply_comment_response_CASE_Map_failure: logos_hashweb_Kb_reply_comment_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_reply_comment_response_t_value {
    pub arm_Map: logos_hashweb_Kb_reply_comment_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_reply_comment_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_reply_comment_response_t {
    pub kind: logos_hashweb_Kb_reply_comment_response_KIND_t,
    pub value: logos_hashweb_Kb_reply_comment_response_t_value,
}
pub type logos_hashweb_Kb_resolve_comment_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_resolve_comment_response_CASE_Map: logos_hashweb_Kb_resolve_comment_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_resolve_comment_response_CASE_Map_failure: logos_hashweb_Kb_resolve_comment_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_resolve_comment_response_t_value {
    pub arm_Map: logos_hashweb_Kb_resolve_comment_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_resolve_comment_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_resolve_comment_response_t {
    pub kind: logos_hashweb_Kb_resolve_comment_response_KIND_t,
    pub value: logos_hashweb_Kb_resolve_comment_response_t_value,
}
pub type logos_hashweb_Kb_set_block_kind_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_set_block_kind_response_CASE_Map: logos_hashweb_Kb_set_block_kind_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_set_block_kind_response_CASE_Map_failure: logos_hashweb_Kb_set_block_kind_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_set_block_kind_response_t_value {
    pub arm_Map: logos_hashweb_Kb_set_block_kind_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_set_block_kind_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_set_block_kind_response_t {
    pub kind: logos_hashweb_Kb_set_block_kind_response_KIND_t,
    pub value: logos_hashweb_Kb_set_block_kind_response_t_value,
}
pub type logos_hashweb_Kb_set_title_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_set_title_response_CASE_Map: logos_hashweb_Kb_set_title_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_set_title_response_CASE_Map_failure: logos_hashweb_Kb_set_title_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_set_title_response_t_value {
    pub arm_Map: logos_hashweb_Kb_set_title_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_set_title_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_set_title_response_t {
    pub kind: logos_hashweb_Kb_set_title_response_KIND_t,
    pub value: logos_hashweb_Kb_set_title_response_t_value,
}
pub type logos_hashweb_Kb_split_block_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_split_block_response_CASE_Map_failure: logos_hashweb_Kb_split_block_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_split_block_response_CASE_Map_focus: logos_hashweb_Kb_split_block_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_split_block_response_t_value {
    pub arm_Map_failure: logos_hashweb_Kb_split_block_response_AR_Map_failure_t,
    pub arm_Map_focus: logos_hashweb_Kb_split_block_response_AR_Map_focus_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_split_block_response_t {
    pub kind: logos_hashweb_Kb_split_block_response_KIND_t,
    pub value: logos_hashweb_Kb_split_block_response_t_value,
}
pub type logos_hashweb_Kb_table_add_col_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_table_add_col_response_CASE_Map: logos_hashweb_Kb_table_add_col_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_table_add_col_response_CASE_Map_failure: logos_hashweb_Kb_table_add_col_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_table_add_col_response_t_value {
    pub arm_Map: logos_hashweb_Kb_table_add_col_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_table_add_col_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_table_add_col_response_t {
    pub kind: logos_hashweb_Kb_table_add_col_response_KIND_t,
    pub value: logos_hashweb_Kb_table_add_col_response_t_value,
}
pub type logos_hashweb_Kb_table_add_row_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_table_add_row_response_CASE_Map: logos_hashweb_Kb_table_add_row_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_table_add_row_response_CASE_Map_failure: logos_hashweb_Kb_table_add_row_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_table_add_row_response_t_value {
    pub arm_Map: logos_hashweb_Kb_table_add_row_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_table_add_row_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_table_add_row_response_t {
    pub kind: logos_hashweb_Kb_table_add_row_response_KIND_t,
    pub value: logos_hashweb_Kb_table_add_row_response_t_value,
}
pub type logos_hashweb_Kb_unmark_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_unmark_response_CASE_Map: logos_hashweb_Kb_unmark_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_unmark_response_CASE_Map_failure: logos_hashweb_Kb_unmark_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_unmark_response_t_value {
    pub arm_Map: logos_hashweb_Kb_unmark_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Kb_unmark_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_unmark_response_t {
    pub kind: logos_hashweb_Kb_unmark_response_KIND_t,
    pub value: logos_hashweb_Kb_unmark_response_t_value,
}
pub type logos_hashweb_Keys_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Keys_response_CASE_Map_failure: logos_hashweb_Keys_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Keys_response_CASE_Map_keys: logos_hashweb_Keys_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Keys_response_t_value {
    pub arm_Map_failure: logos_hashweb_Keys_response_AR_Map_failure_t,
    pub arm_Map_keys: logos_hashweb_Keys_response_AR_Map_keys_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Keys_response_t {
    pub kind: logos_hashweb_Keys_response_KIND_t,
    pub value: logos_hashweb_Keys_response_t_value,
}
pub type logos_hashweb_Kv_objects_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kv_objects_response_CASE_Map_failure: logos_hashweb_Kv_objects_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kv_objects_response_CASE_Map_objects: logos_hashweb_Kv_objects_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kv_objects_response_t_value {
    pub arm_Map_failure: logos_hashweb_Kv_objects_response_AR_Map_failure_t,
    pub arm_Map_objects: logos_hashweb_Kv_objects_response_AR_Map_objects_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kv_objects_response_t {
    pub kind: logos_hashweb_Kv_objects_response_KIND_t,
    pub value: logos_hashweb_Kv_objects_response_t_value,
}
pub type logos_hashweb_Leave_space_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Leave_space_response_CASE_Map: logos_hashweb_Leave_space_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Leave_space_response_CASE_Map_failure: logos_hashweb_Leave_space_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Leave_space_response_t_value {
    pub arm_Map: logos_hashweb_Leave_space_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Leave_space_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Leave_space_response_t {
    pub kind: logos_hashweb_Leave_space_response_KIND_t,
    pub value: logos_hashweb_Leave_space_response_t_value,
}
pub type logos_hashweb_Mark_range_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Mark_range_response_CASE_Map_failure: logos_hashweb_Mark_range_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Mark_range_response_CASE_Map_op: logos_hashweb_Mark_range_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Mark_range_response_t_value {
    pub arm_Map_failure: logos_hashweb_Mark_range_response_AR_Map_failure_t,
    pub arm_Map_op: logos_hashweb_Mark_range_response_AR_Map_op_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Mark_range_response_t {
    pub kind: logos_hashweb_Mark_range_response_KIND_t,
    pub value: logos_hashweb_Mark_range_response_t_value,
}
pub type logos_hashweb_Marked_spans_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Marked_spans_response_CASE_Map_failure: logos_hashweb_Marked_spans_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Marked_spans_response_CASE_Map_spans: logos_hashweb_Marked_spans_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Marked_spans_response_t_value {
    pub arm_Map_failure: logos_hashweb_Marked_spans_response_AR_Map_failure_t,
    pub arm_Map_spans: logos_hashweb_Marked_spans_response_AR_Map_spans_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Marked_spans_response_t {
    pub kind: logos_hashweb_Marked_spans_response_KIND_t,
    pub value: logos_hashweb_Marked_spans_response_t_value,
}
pub type logos_hashweb_Move_element_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Move_element_response_CASE_Map: logos_hashweb_Move_element_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Move_element_response_CASE_Map_failure: logos_hashweb_Move_element_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Move_element_response_t_value {
    pub arm_Map: logos_hashweb_Move_element_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Move_element_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Move_element_response_t {
    pub kind: logos_hashweb_Move_element_response_KIND_t,
    pub value: logos_hashweb_Move_element_response_t_value,
}
pub type logos_hashweb_Object_kind_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Object_kind_response_CASE_Map: logos_hashweb_Object_kind_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Object_kind_response_CASE_Map_failure: logos_hashweb_Object_kind_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Object_kind_response_t_value {
    pub arm_Map: logos_hashweb_Object_kind_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Object_kind_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Object_kind_response_t {
    pub kind: logos_hashweb_Object_kind_response_KIND_t,
    pub value: logos_hashweb_Object_kind_response_t_value,
}
pub type logos_hashweb_Open_object_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Open_object_response_CASE_Map_failure: logos_hashweb_Open_object_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Open_object_response_CASE_Map_obj: logos_hashweb_Open_object_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Open_object_response_t_value {
    pub arm_Map_failure: logos_hashweb_Open_object_response_AR_Map_failure_t,
    pub arm_Map_obj: logos_hashweb_Open_object_response_AR_Map_obj_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Open_object_response_t {
    pub kind: logos_hashweb_Open_object_response_KIND_t,
    pub value: logos_hashweb_Open_object_response_t_value,
}
pub type logos_hashweb_Place_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Place_response_CASE_Map_failure: logos_hashweb_Place_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Place_response_CASE_Map_op: logos_hashweb_Place_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Place_response_t_value {
    pub arm_Map_failure: logos_hashweb_Place_response_AR_Map_failure_t,
    pub arm_Map_op: logos_hashweb_Place_response_AR_Map_op_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Place_response_t {
    pub kind: logos_hashweb_Place_response_KIND_t,
    pub value: logos_hashweb_Place_response_t_value,
}
pub type logos_hashweb_Placement_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Placement_response_CASE_Map_failure: logos_hashweb_Placement_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Placement_response_CASE_Map_placement: logos_hashweb_Placement_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Placement_response_t_value {
    pub arm_Map_failure: logos_hashweb_Placement_response_AR_Map_failure_t,
    pub arm_Map_placement: logos_hashweb_Placement_response_AR_Map_placement_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Placement_response_t {
    pub kind: logos_hashweb_Placement_response_KIND_t,
    pub value: logos_hashweb_Placement_response_t_value,
}
pub type logos_hashweb_Position_of_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Position_of_response_CASE_Map: logos_hashweb_Position_of_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Position_of_response_CASE_Map_failure: logos_hashweb_Position_of_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Position_of_response_t_value {
    pub arm_Map: logos_hashweb_Position_of_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Position_of_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Position_of_response_t {
    pub kind: logos_hashweb_Position_of_response_KIND_t,
    pub value: logos_hashweb_Position_of_response_t_value,
}
pub type logos_hashweb_Presence_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Presence_response_CASE_Map_failure: logos_hashweb_Presence_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Presence_response_CASE_Map_peers: logos_hashweb_Presence_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Presence_response_t_value {
    pub arm_Map_failure: logos_hashweb_Presence_response_AR_Map_failure_t,
    pub arm_Map_peers: logos_hashweb_Presence_response_AR_Map_peers_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Presence_response_t {
    pub kind: logos_hashweb_Presence_response_KIND_t,
    pub value: logos_hashweb_Presence_response_t_value,
}
pub type logos_hashweb_Provide_bytes_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Provide_bytes_response_CASE_Map_artifact: logos_hashweb_Provide_bytes_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Provide_bytes_response_CASE_Map_failure: logos_hashweb_Provide_bytes_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Provide_bytes_response_t_value {
    pub arm_Map_artifact: logos_hashweb_Provide_bytes_response_AR_Map_artifact_t,
    pub arm_Map_failure: logos_hashweb_Provide_bytes_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Provide_bytes_response_t {
    pub kind: logos_hashweb_Provide_bytes_response_KIND_t,
    pub value: logos_hashweb_Provide_bytes_response_t_value,
}
pub type logos_hashweb_Put_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Put_response_CASE_Map_failure: logos_hashweb_Put_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Put_response_CASE_Map_op: logos_hashweb_Put_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Put_response_t_value {
    pub arm_Map_failure: logos_hashweb_Put_response_AR_Map_failure_t,
    pub arm_Map_op: logos_hashweb_Put_response_AR_Map_op_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Put_response_t {
    pub kind: logos_hashweb_Put_response_KIND_t,
    pub value: logos_hashweb_Put_response_t_value,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Read_key_response_AR_Map_values_t {
    pub values: *const logos_hashweb_Kv_value_t,
    pub values_count: usize,
}
pub type logos_hashweb_Resolve_artifact_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Resolve_artifact_response_CASE_Map: logos_hashweb_Resolve_artifact_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Resolve_artifact_response_CASE_Map_failure: logos_hashweb_Resolve_artifact_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Resolve_artifact_response_t_value {
    pub arm_Map: logos_hashweb_Resolve_artifact_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Resolve_artifact_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Resolve_artifact_response_t {
    pub kind: logos_hashweb_Resolve_artifact_response_KIND_t,
    pub value: logos_hashweb_Resolve_artifact_response_t_value,
}
pub type logos_hashweb_Resolve_bytes_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Resolve_bytes_response_CASE_Map: logos_hashweb_Resolve_bytes_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Resolve_bytes_response_CASE_Map_failure: logos_hashweb_Resolve_bytes_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Resolve_bytes_response_t_value {
    pub arm_Map: logos_hashweb_Resolve_bytes_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Resolve_bytes_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Resolve_bytes_response_t {
    pub kind: logos_hashweb_Resolve_bytes_response_KIND_t,
    pub value: logos_hashweb_Resolve_bytes_response_t_value,
}
pub type logos_hashweb_Snapshot_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Snapshot_response_CASE_Map_failure: logos_hashweb_Snapshot_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Snapshot_response_CASE_Map_snapshot: logos_hashweb_Snapshot_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Snapshot_response_t_value {
    pub arm_Map_failure: logos_hashweb_Snapshot_response_AR_Map_failure_t,
    pub arm_Map_snapshot: logos_hashweb_Snapshot_response_AR_Map_snapshot_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Snapshot_response_t {
    pub kind: logos_hashweb_Snapshot_response_KIND_t,
    pub value: logos_hashweb_Snapshot_response_t_value,
}
pub type logos_hashweb_Space_status_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Space_status_response_CASE_Map_failure: logos_hashweb_Space_status_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Space_status_response_CASE_Map_status: logos_hashweb_Space_status_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Space_status_response_t_value {
    pub arm_Map_failure: logos_hashweb_Space_status_response_AR_Map_failure_t,
    pub arm_Map_status: logos_hashweb_Space_status_response_AR_Map_status_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Space_status_response_t {
    pub kind: logos_hashweb_Space_status_response_KIND_t,
    pub value: logos_hashweb_Space_status_response_t_value,
}
pub type logos_hashweb_Text_insert_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Text_insert_response_CASE_Map_failure: logos_hashweb_Text_insert_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Text_insert_response_CASE_Map_op: logos_hashweb_Text_insert_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Text_insert_response_t_value {
    pub arm_Map_failure: logos_hashweb_Text_insert_response_AR_Map_failure_t,
    pub arm_Map_op: logos_hashweb_Text_insert_response_AR_Map_op_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Text_insert_response_t {
    pub kind: logos_hashweb_Text_insert_response_KIND_t,
    pub value: logos_hashweb_Text_insert_response_t_value,
}
pub type logos_hashweb_Text_remove_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Text_remove_response_CASE_Map: logos_hashweb_Text_remove_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Text_remove_response_CASE_Map_failure: logos_hashweb_Text_remove_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Text_remove_response_t_value {
    pub arm_Map: logos_hashweb_Text_remove_response_AR_Map_t,
    pub arm_Map_failure: logos_hashweb_Text_remove_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Text_remove_response_t {
    pub kind: logos_hashweb_Text_remove_response_KIND_t,
    pub value: logos_hashweb_Text_remove_response_t_value,
}
pub type logos_hashweb_Text_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Text_response_CASE_Map_failure: logos_hashweb_Text_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Text_response_CASE_Map_text: logos_hashweb_Text_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Text_response_t_value {
    pub arm_Map_failure: logos_hashweb_Text_response_AR_Map_failure_t,
    pub arm_Map_text: logos_hashweb_Text_response_AR_Map_text_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Text_response_t {
    pub kind: logos_hashweb_Text_response_KIND_t,
    pub value: logos_hashweb_Text_response_t_value,
}
pub type logos_hashweb_Unmark_range_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Unmark_range_response_CASE_Map_failure: logos_hashweb_Unmark_range_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Unmark_range_response_CASE_Map_op: logos_hashweb_Unmark_range_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Unmark_range_response_t_value {
    pub arm_Map_failure: logos_hashweb_Unmark_range_response_AR_Map_failure_t,
    pub arm_Map_op: logos_hashweb_Unmark_range_response_AR_Map_op_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Unmark_range_response_t {
    pub kind: logos_hashweb_Unmark_range_response_KIND_t,
    pub value: logos_hashweb_Unmark_range_response_t_value,
}
pub type logos_hashweb_Kb_comments_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_comments_response_CASE_Map_failure: logos_hashweb_Kb_comments_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_comments_response_CASE_Map_threads: logos_hashweb_Kb_comments_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_comments_response_t_value {
    pub arm_Map_failure: logos_hashweb_Kb_comments_response_AR_Map_failure_t,
    pub arm_Map_threads: logos_hashweb_Kb_comments_response_AR_Map_threads_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_comments_response_t {
    pub kind: logos_hashweb_Kb_comments_response_KIND_t,
    pub value: logos_hashweb_Kb_comments_response_t_value,
}
pub type logos_hashweb_Kb_embed_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_embed_CASE_Map_index_kind_payload: logos_hashweb_Kb_embed_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_embed_CASE_Page: logos_hashweb_Kb_embed_KIND_t = 1;
pub const LOGOS_ARM_hashweb_Kb_embed_CASE_Table: logos_hashweb_Kb_embed_KIND_t = 2;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_embed_t_value {
    pub arm_Map_index_kind_payload: logos_hashweb_Kb_embed_AR_Map_index_kind_payload_t,
    pub arm_Page: logos_hashweb_Kb_embed_AR_Page_t,
    pub arm_Table: logos_hashweb_Kb_embed_AR_Table_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_embed_t {
    pub kind: logos_hashweb_Kb_embed_KIND_t,
    pub value: logos_hashweb_Kb_embed_t_value,
}
pub type logos_hashweb_Kb_page_dag_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_page_dag_response_CASE_Map_dag: logos_hashweb_Kb_page_dag_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_page_dag_response_CASE_Map_failure: logos_hashweb_Kb_page_dag_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_page_dag_response_t_value {
    pub arm_Map_dag: logos_hashweb_Kb_page_dag_response_AR_Map_dag_t,
    pub arm_Map_failure: logos_hashweb_Kb_page_dag_response_AR_Map_failure_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_page_dag_response_t {
    pub kind: logos_hashweb_Kb_page_dag_response_KIND_t,
    pub value: logos_hashweb_Kb_page_dag_response_t_value,
}
pub type logos_hashweb_Read_key_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Read_key_response_CASE_Map_failure: logos_hashweb_Read_key_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Read_key_response_CASE_Map_values: logos_hashweb_Read_key_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Read_key_response_t_value {
    pub arm_Map_failure: logos_hashweb_Read_key_response_AR_Map_failure_t,
    pub arm_Map_values: logos_hashweb_Read_key_response_AR_Map_values_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Read_key_response_t {
    pub kind: logos_hashweb_Read_key_response_KIND_t,
    pub value: logos_hashweb_Read_key_response_t_value,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_leaf_t {
    pub block: logos_hashweb_Kb_block_t,
    pub embeds: *const logos_hashweb_Kb_embed_t,
    pub embeds_count: usize,
    pub kind: *const ::std::ffi::c_char,
    pub number: u32,
    pub spans: *const logos_hashweb_Span_t,
    pub spans_count: usize,
    pub text: *const ::std::ffi::c_char,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_node_AR_Map_leaf_t {
    pub leaf: logos_hashweb_Kb_leaf_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_page_render_t {
    pub has_body_obj: bool,
    pub body_obj: logos_hashweb_Id_t,
    pub has_body_origin: bool,
    pub body_origin: logos_hashweb_Id_t,
    pub leaves: *const logos_hashweb_Kb_leaf_t,
    pub leaves_count: usize,
    pub title: *const ::std::ffi::c_char,
    pub title_conflict: *const *const ::std::ffi::c_char,
    pub title_conflict_count: usize,
    pub tree: *const logos_hashweb_Kb_node_t,
    pub tree_count: usize,
}
pub type logos_hashweb_Kb_node_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_node_CASE_Map_children_container: logos_hashweb_Kb_node_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_node_CASE_Map_leaf: logos_hashweb_Kb_node_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_node_t_value {
    pub arm_Map_children_container: logos_hashweb_Kb_node_AR_Map_children_container_t,
    pub arm_Map_leaf: logos_hashweb_Kb_node_AR_Map_leaf_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_node_t {
    pub kind: logos_hashweb_Kb_node_KIND_t,
    pub value: logos_hashweb_Kb_node_t_value,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_page_blocks_response_AR_Map_page_t {
    pub page: logos_hashweb_Kb_page_render_t,
}
pub type logos_hashweb_Kb_page_blocks_response_KIND_t = u32;
pub const LOGOS_ARM_hashweb_Kb_page_blocks_response_CASE_Map_failure: logos_hashweb_Kb_page_blocks_response_KIND_t = 0;
pub const LOGOS_ARM_hashweb_Kb_page_blocks_response_CASE_Map_page: logos_hashweb_Kb_page_blocks_response_KIND_t = 1;
#[repr(C)]
#[derive(Clone, Copy)]
pub union logos_hashweb_Kb_page_blocks_response_t_value {
    pub arm_Map_failure: logos_hashweb_Kb_page_blocks_response_AR_Map_failure_t,
    pub arm_Map_page: logos_hashweb_Kb_page_blocks_response_AR_Map_page_t,
}
#[repr(C)]
#[derive(Clone, Copy)]
pub struct logos_hashweb_Kb_page_blocks_response_t {
    pub kind: logos_hashweb_Kb_page_blocks_response_KIND_t,
    pub value: logos_hashweb_Kb_page_blocks_response_t_value,
}
pub type logos_hashweb_Announce_presence_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Space_t, logos_tstr_size_2_4096_t, *mut logos_hashweb_Announce_presence_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Apply_frame_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_bstr_size_1_16777216_t, usize, logos_hashweb_Space_t, *mut logos_hashweb_Apply_frame_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Constants_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *mut logos_hashweb_Id_t, *mut logos_hashweb_Id_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Cursor_create_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, u32, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Cursor_create_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Cursor_delete_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, bool, u32, logos_hashweb_Cursor_t, logos_hashweb_Space_t, *mut logos_hashweb_Cursor_delete_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Cursor_drop_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Cursor_t, logos_hashweb_Space_t, *mut logos_hashweb_Cursor_drop_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Cursor_insert_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Cursor_t, logos_hashweb_Space_t, logos_tstr_size_1_1048576_t, *mut logos_hashweb_Cursor_insert_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Cursor_move_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Cursor_t, u32, logos_hashweb_Space_t, *mut logos_hashweb_Cursor_move_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Cursor_position_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Cursor_t, logos_hashweb_Space_t, *mut logos_hashweb_Cursor_position_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Delete_key_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_tstr_size_0_65536_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Delete_key_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Derive_id_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Kind_t, *const logos_hashweb_Id_t, *mut logos_hashweb_Id_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Element_at_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, u32, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Element_at_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Insert_ref_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, u32, *const logos_hashweb_Id_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Insert_ref_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Join_space_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Space_t, *mut logos_hashweb_Join_space_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_add_comment_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, u32, logos_hashweb_Space_t, u32, *mut logos_hashweb_Kb_add_comment_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_append_block_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_append_block_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_comments_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_comments_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_create_page_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, bool, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_create_page_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_delete_page_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_delete_page_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_drop_block_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Kb_drop_block_request_Dir_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *const logos_hashweb_Id_t, *const logos_hashweb_Id_t, *mut logos_hashweb_Kb_drop_block_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_drop_to_end_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *const logos_hashweb_Id_t, *mut logos_hashweb_Kb_drop_to_end_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_edit_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_tstr_size_0_1048576_t, u32, u32, logos_hashweb_Space_t, *mut logos_hashweb_Kb_edit_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_insert_block_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_tstr_size_0_32_t, bool, *const logos_hashweb_Id_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_insert_block_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_insert_image_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_bstr_size_1_16777216_t, usize, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_insert_image_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_insert_page_link_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, u32, logos_hashweb_Space_t, *const logos_hashweb_Id_t, *mut logos_hashweb_Kb_insert_page_link_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_insert_table_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, u32, logos_hashweb_Space_t, *mut logos_hashweb_Kb_insert_table_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_join_block_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_join_block_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_make_heading_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_make_heading_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_make_region_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, *const logos_hashweb_Kb_make_region_request_Kind_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_make_region_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_mark_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, u32, logos_tstr_size_1_1024_t, logos_hashweb_Space_t, u32, logos_tstr_size_0_65536_t, *mut logos_hashweb_Kb_mark_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_move_block_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, i32, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_move_block_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_move_page_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *const logos_hashweb_Id_t, *const logos_hashweb_Kb_move_page_request_Zone_t, *mut logos_hashweb_Kb_move_page_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_open_page_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_open_page_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_page_blocks_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_page_blocks_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_page_dag_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, bool, u32, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_page_dag_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_page_tree_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_page_tree_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_paste_markdown_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, u32, logos_tstr_size_1_1048576_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_paste_markdown_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_reply_comment_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, bool, logos_tstr_size_0_64_t, logos_hashweb_Space_t, *const logos_hashweb_Id_t, logos_tstr_size_1_65536_t, *mut logos_hashweb_Kb_reply_comment_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_resolve_comment_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *const logos_hashweb_Id_t, *mut logos_hashweb_Kb_resolve_comment_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_set_block_kind_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_tstr_size_0_256_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_set_block_kind_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_set_title_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, logos_tstr_size_0_4096_t, *mut logos_hashweb_Kb_set_title_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_split_block_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, u32, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Kb_split_block_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_table_add_col_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Space_t, *const logos_hashweb_Id_t, *mut logos_hashweb_Kb_table_add_col_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_table_add_row_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Space_t, *const logos_hashweb_Id_t, *mut logos_hashweb_Kb_table_add_row_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kb_unmark_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, u32, logos_tstr_size_1_1024_t, logos_hashweb_Space_t, u32, *mut logos_hashweb_Kb_unmark_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Keys_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Keys_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Kv_objects_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Space_t, *mut logos_hashweb_Kv_objects_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Leave_space_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Space_t, *mut logos_hashweb_Leave_space_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_List_spaces_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *mut *mut logos_hashweb_Space_t, *mut usize, *mut *mut logos_hashweb_Space_t, *mut usize) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Mark_range_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, bool, bool, u32, logos_tstr_size_1_1024_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, u32, logos_tstr_size_0_65536_t, *mut logos_hashweb_Mark_range_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Marked_spans_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Marked_spans_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Move_element_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, u32, *const logos_hashweb_Id_t, logos_hashweb_Space_t, u32, *mut logos_hashweb_Move_element_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Object_kind_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Object_kind_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Open_object_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Kind_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Open_object_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Place_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Place_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Placement_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Placement_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Position_of_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Position_of_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Presence_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Space_t, *mut logos_hashweb_Presence_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Provide_bytes_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_bstr_size_0_16777216_t, usize, logos_hashweb_Space_t, *mut logos_hashweb_Provide_bytes_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Put_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_tstr_size_0_65536_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *const logos_hashweb_Put_value_t, *mut logos_hashweb_Put_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Read_key_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_tstr_size_0_65536_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Read_key_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Resolve_artifact_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Resolve_artifact_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Resolve_bytes_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Resolve_bytes_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Set_offline_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, bool, *mut bool) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Snapshot_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Space_t, *mut logos_hashweb_Snapshot_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Space_status_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, logos_hashweb_Space_t, *mut logos_hashweb_Space_status_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Status_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *mut bool, *mut logos_tstr_size_1_512_t, *mut u64, *mut u64, *mut u64, *mut logos_hashweb_Network_state_t, *mut u64) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Text_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Text_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Text_insert_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, u32, *const logos_hashweb_Id_t, logos_hashweb_Space_t, logos_tstr_size_1_1048576_t, *mut logos_hashweb_Text_insert_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Text_remove_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, u32, u32, *const logos_hashweb_Id_t, logos_hashweb_Space_t, *mut logos_hashweb_Text_remove_response_t) -> sdk__::abi::c::logos_result_t;
pub type logos_hashweb_Unmark_range_FN_t = unsafe extern "C" fn(*mut sdk__::abi::c::logos_module_context_t, *mut sdk__::abi::c::logos_response_owner_t, u32, logos_tstr_size_1_1024_t, *const logos_hashweb_Id_t, logos_hashweb_Space_t, u32, *mut logos_hashweb_Unmark_range_response_t) -> sdk__::abi::c::logos_result_t;
}
