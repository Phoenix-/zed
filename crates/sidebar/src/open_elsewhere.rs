//! Marks threads whose sessions are open in another app.
//!
//! Some agents can't share a session between processes, and report the app
//! that has a session open (a desktop app, an editor, a terminal). Such a thread
//! shows a muted title, says where it is open under it, and explains on hover
//! what to do. Clicking it still opens it: the agent then answers with an error
//! that says the same.

use agent_ui::{
    open_elsewhere_store::OpenElsewhereStore, session_auto_import::SessionSource,
    thread_metadata_store::ThreadMetadata,
};
use gpui::{AnyElement, App, Context, SharedString};
use ui::{Tooltip, prelude::*};

use crate::Sidebar;

const MAX_HOLDER_LEN: usize = 32;

/// The app that has the thread's session open, as its agent last listed it.
pub(crate) fn holder(metadata: &ThreadMetadata, cx: &App) -> Option<SharedString> {
    let session_id = metadata.session_id.as_ref()?;
    OpenElsewhereStore::try_global(cx)?
        .read(cx)
        .holder(&SessionSource::of_thread(metadata), session_id)
        .cloned()
}

/// The line under a thread's title: where its parent is, and where else the
/// thread is open.
pub(crate) fn caption(
    parent_hint: Option<SharedString>,
    holder: Option<&SharedString>,
) -> Option<SharedString> {
    let open_elsewhere = holder.map(|holder| {
        format!(
            "open in {}",
            util::truncate_and_trailoff(holder, MAX_HOLDER_LEN)
        )
    });
    match (parent_hint, open_elsewhere) {
        (Some(parent_hint), Some(open_elsewhere)) => {
            Some(format!("{parent_hint} • {open_elsewhere}").into())
        }
        (Some(parent_hint), None) => Some(parent_hint),
        (None, Some(open_elsewhere)) => Some(open_elsewhere.into()),
        (None, None) => None,
    }
}

impl Sidebar {
    pub(crate) fn observe_open_elsewhere(cx: &mut Context<Self>) {
        if let Some(store) = OpenElsewhereStore::try_global(cx) {
            cx.observe(&store, |_this, _store, cx| cx.notify()).detach();
        }
    }

    pub(crate) fn render_thread_tooltip(
        &self,
        metadata: &ThreadMetadata,
        is_active: bool,
        row: AnyElement,
        cx: &App,
    ) -> AnyElement {
        let origin = self
            .contents
            .display_origin_labels
            .get(&metadata.thread_id)
            .filter(|_| Self::compact_session_item(is_active, cx));
        let Some(text) = thread_tooltip(origin, holder(metadata, cx).as_ref()) else {
            return row;
        };
        div()
            .id(SharedString::from(format!(
                "thread-tooltip-{}",
                metadata.thread_id.to_key_string()
            )))
            .w_full()
            .tooltip(Tooltip::text(text))
            .child(row)
            .into_any_element()
    }
}

fn thread_tooltip(
    origin: Option<&SharedString>,
    holder: Option<&SharedString>,
) -> Option<SharedString> {
    let Some(holder) = holder else {
        return origin.cloned();
    };
    let message = format!("This session is open in {holder}; close it there to continue it here.");
    Some(match origin {
        Some(origin) => format!("{origin}\n{message}").into(),
        None => message.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_thread_tooltip() {
        let project = SharedString::from("project-a");
        let desktop = SharedString::from("Codex Desktop");
        let message = "This session is open in Codex Desktop; close it there to continue it here.";
        assert_eq!(thread_tooltip(None, None), None);
        assert_eq!(thread_tooltip(Some(&project), None), Some(project.clone()));
        assert_eq!(
            thread_tooltip(None, Some(&desktop)).as_deref(),
            Some(message)
        );
        assert_eq!(
            thread_tooltip(Some(&project), Some(&desktop)),
            Some(format!("project-a\n{message}").into())
        );
    }

    #[test]
    fn test_caption() {
        let desktop = SharedString::from("Codex Desktop");
        assert_eq!(caption(None, None), None);
        assert_eq!(
            caption(Some("from Coordinator".into()), None).as_deref(),
            Some("from Coordinator")
        );
        assert_eq!(
            caption(None, Some(&desktop)).as_deref(),
            Some("open in Codex Desktop")
        );
        assert_eq!(
            caption(Some("from Coordinator".into()), Some(&desktop)).as_deref(),
            Some("from Coordinator • open in Codex Desktop")
        );
        let long =
            SharedString::from("a terminal codex started from a very long folder (pid 20796)");
        let caption = caption(None, Some(&long)).expect("caption");
        assert!(caption.starts_with("open in a terminal codex"), "{caption}");
        assert!(caption.ends_with('…'), "{caption}");
    }
}
