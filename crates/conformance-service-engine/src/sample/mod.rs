pub mod assignment;
pub mod blob;
pub mod blob_boot;
pub mod blob_parts;
pub mod blob_promote;
pub mod blob_verified;
pub mod blob_view;
pub mod counted;
pub mod counter;
pub mod cron;
pub mod declarative;
pub mod engine;
pub mod engine_persistence;
pub mod engine_pipeline;
pub mod erase;
pub mod gate;
pub mod gated;
pub mod graphql;
pub mod latch;
pub mod library;
pub mod linked;
pub mod mirror;
pub mod note;
pub mod offer;
pub mod outbox;
pub mod paged;
pub mod pipeline;
pub mod pipeline_support;
pub mod presence;
pub mod principal;
pub mod reactions;
pub mod relays;
pub mod render;
pub mod roster;
pub mod spy;
pub mod staffing;
pub mod stream;
pub mod titles;
pub mod transport;
pub mod visible;
pub mod widget;
pub mod widget_tag;

use sqlx::PgPool;
use sqlx::migrate::{MigrateError, Migrator};

fn migrator() -> Migrator {
    let mut migrator = sqlx::migrate!("./migrations");
    migrator.set_ignore_missing(true);
    migrator
}

pub async fn migrate(pool: &PgPool) -> Result<(), MigrateError> {
    migrator().run(pool).await
}

pub const TABLES: &[&str] = &[
    "sample_member",
    "sample_assignment",
    "sample_assignment_link",
    "sample_note",
    "sample_relay_row",
    "sample_relay_claim",
    "sample_kv_pending",
    "sample_leader_run",
    "sample_staged_impact",
    "sample_cron_run",
    "sample_backfill",
    "se_stub_effect",
    "sample_widget",
    "sample_counter_crud",
    "sample_counter_soft",
    "sample_counter_soft_fact",
    "sample_counter_full_event",
    "sample_counter_full_snapshot",
    "sample_doc",
    "sample_erase_note",
    "sample_erase_memo",
    "sample_erase_memo_fact",
    "sample_erase_ledger_event",
    "sample_erase_ledger_snapshot",
    "sample_widget_tag",
];

pub use mirror::{
    DIRECTORY_MIRROR, KnownUserRow, REQUIRED_USER_KEY, SampleDirectory, SamplePublishedUser,
    backfills, directory_mirror, directory_mirror_handle, known_users, mirror_dead_letters,
    publish_offer_manifest, publish_required_user, publish_roster, publish_versioned_user,
    read_offer_manifest, replace_known_users, required_key_mirror, retract_required_user,
    retract_user, user_prefix,
};

pub use counter::{
    BumpCrud, BumpFull, BumpFullCmd, BumpSoft, CoarseCounterFault, CounterError, CounterEvent,
    CounterFault, CounterState, CounterView, CrudCounter, FullCounter, FullCounterProjector,
    OpenCrud, OpenFull, OpenSoft, SoftCounter, bump_full_coords, erase_author, open_crud,
    open_full, open_soft, replay_from_scratch,
};
pub use declarative::{
    DECLARATIVE_MIRROR, DeclKey, declarative_mirror, known_group_name as declarative_group_name,
    known_user_email as declarative_user_email,
};

pub use cron::{
    FailingCronJob, SampleCronJob, claimed_slots, completed_slots, cron_pods, cron_runs,
};

pub use roster::{KnownUserNoun, RosterUserView, RosterUsers};

pub use staffing::{
    SamplePublishedGroup, known_group_name, known_members, publish_group, retract_user_membership,
    staffing_mirror,
};

pub use blob::{
    AttachDoc, AttachOwnedDoc, Attachment, DeleteDoc, DetachDoc, DocRow, DocStore, RepointDoc,
    attach_doc, attach_owned_doc, delete_doc, detach_doc, repoint_doc,
};
pub use blob_boot::{
    boot_blob_fault_engine, boot_blob_policy_engine, boot_unhonoured_upload_seam_engine,
};
pub use blob_parts::{AttachDocInParts, attach_doc_in_parts, boot_blob_parts_engine};
pub use blob_promote::{
    PROBE_SUBJECT_PREFIX, PromoteDoc, PromotePolicy, PromoteReference, PromotionProbed,
    boot_blob_promote_engine, probe_on_upload, promote_doc, promote_reference,
};
pub use blob_verified::{
    AttachVerifiedDoc, AttachmentUploaded, attach_verified_doc, fault_on_upload,
    impact_doc_on_upload, refuse_upload,
};
pub use blob_view::{Doc, DocProjector, DocView};
pub use engine::{
    FAST_PRESENCE_TTL, SAMPLE_JOB, SAMPLE_RELAY, SLOW_PRESENCE_TTL, boot_dual_presence_engine,
    boot_presence_engine, boot_render_engine, boot_sample_engine, engine_config,
};
pub use engine_persistence::{boot_persistence_engine, boot_serialization_engine};
pub use engine_pipeline::{
    boot_blob_engine, boot_delete_policy_engine, boot_offer_engine, boot_offer_engine_beating,
    boot_offer_engine_leased, boot_offer_engine_reconciling, boot_offer_trigger_engine,
    boot_panic_engine, boot_pipeline_engine, boot_policy_engine, boot_transition_policy_engine,
    boot_unhonoured_seam_engine,
};

pub use assignment::{
    Assignment, AssignmentFacts, AssignmentProjector, AssignmentRow, AssignmentStore,
    AssignmentView,
};
pub use gate::Gate;
pub use gated::{
    AssignmentVisibility, GatedAssignmentProjector, GatedAssignmentView, Mode, reasons,
};
pub use linked::{LINK_NAMESPACE, LinkedAssignments, link_assignment};
pub use note::{Note, NoteFacts, NoteKey, NoteProjector, NoteView};
pub use offer::{
    MintThenReject, PublishedWidget, WIDGET_OFFER_PREFIX, WidgetOffer, mint_then_reject,
    offer_bucket, offer_dirty_keys, published_widget, seed_bucket, widget_key,
};
pub use outbox::{Relayed, delivered_event_ids, relayed_coords, stage_outbox_row};
pub use paged::{
    AssignmentPage, CohortAssignments, CohortIndexedAssignments, PagedAssignments,
    PerImpactAssignments, ThresholdAssignments,
};
pub use pipeline::{
    CloseWidget, CreateWidget, DeleteWidget, DetonateWidget, ImportWidgets, LockWidget, MintSecret,
    RelabelWidget, SampleFault, SampleReactionFault, ScheduleCreate, WidgetCreated, close_widget,
    create_widget, create_widget_coords, delete_widget, detonate_widget, detonate_widget_coords,
    import_widgets, lock_widget, lock_widget_coords, mint_secret, relabel_widget, schedule_create,
};
pub use presence::{
    Cursor, CursorKey, CursorValue, CursorView, Typing, TypingKey, TypingValue, TypingView,
    cursor_key, cursor_value, cursor_window, typing_key, typing_value, typing_window,
};
pub use principal::{
    FailingPrincipalResolver, SamplePrincipal, SamplePrincipalResolver, SampleRls,
};
pub use relays::{
    BusySampleRelay, FailingSampleRelay, LeaderRunSampleRelay, RowClaimSampleRelay, SampleKvSource,
    SampleRoster,
};
pub use spy::{CohortMode, Spy, SpyAssignments, WindowMode, assignment_key};
pub use stream::{NoteBody, NoteBodyState, SyntheticSource, note_body_runtime};
pub use titles::{MiskeyedProjector, TitleFacts, TitleProjector, TitleView};
pub use transport::{
    RecordingTransport, SAMPLE_CHANNEL, StagingGate, StagingTransport, staged_impacts,
};
pub use visible::{SnapshotAssignmentVisibility, VisibleAssignments};
pub use widget::{Widget, WidgetFacts, WidgetProjector, WidgetRow, WidgetStore, WidgetView};
pub use widget_tag::{
    DeleteWidgetTag, SetWidgetTag, WidgetTag, WidgetTagStore, delete_widget_tag, set_widget_tag,
};
