use editor::Editor;
use gpui::{
    App, Context, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable, Render, WeakEntity,
    Window,
};
use menu::{Cancel, Confirm};
use ui::{Modal, ModalFooter, ModalHeader, Section, prelude::*};
use util::ResultExt as _;
use workspace::ModalView;

use crate::{SessionGroupMoveRequest, Sidebar};

pub(crate) struct GroupNameModal {
    editor: Entity<Editor>,
    sidebar: WeakEntity<Sidebar>,
    service_id: String,
    target: Option<SessionGroupMoveRequest>,
}

impl GroupNameModal {
    pub(crate) fn new(
        sidebar: WeakEntity<Sidebar>,
        service_id: String,
        target: Option<SessionGroupMoveRequest>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let editor = cx.new(|cx| {
            let mut editor = Editor::single_line(window, cx);
            editor.set_placeholder_text("Group name", window, cx);
            editor
        });
        Self {
            editor,
            sidebar,
            service_id,
            target,
        }
    }

    fn confirm(&mut self, _: &Confirm, _window: &mut Window, cx: &mut Context<Self>) {
        let name = self.editor.read(cx).text(cx).trim().to_owned();
        if name.is_empty() {
            return;
        }
        self.sidebar
            .update(cx, |sidebar, cx| {
                sidebar.create_named_session_group(
                    self.service_id.clone(),
                    name,
                    self.target.clone(),
                    cx,
                );
            })
            .log_err();
        cx.emit(DismissEvent);
    }

    fn cancel(&mut self, _: &Cancel, _window: &mut Window, cx: &mut Context<Self>) {
        cx.emit(DismissEvent);
    }
}

impl EventEmitter<DismissEvent> for GroupNameModal {}
impl ModalView for GroupNameModal {}
impl Focusable for GroupNameModal {
    fn focus_handle(&self, cx: &App) -> FocusHandle {
        self.editor.focus_handle(cx)
    }
}

impl Render for GroupNameModal {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        v_flex()
            .key_context("GroupNameModal")
            .track_focus(&self.editor.focus_handle(cx))
            .on_action(cx.listener(Self::confirm))
            .on_action(cx.listener(Self::cancel))
            .capture_action(
                cx.listener(|this, _: &editor::actions::Newline, window, cx| {
                    this.confirm(&Confirm, window, cx);
                }),
            )
            .w(rems(24.))
            .elevation_3(cx)
            .child(
                Modal::new("new-session-group", None)
                    .header(ModalHeader::new().headline("New Group"))
                    .section(Section::new().child(self.editor.clone()))
                    .footer(ModalFooter::new().end_slot(
                        Button::new("create-group", "Create").on_click(
                            cx.listener(|this, _, window, cx| this.confirm(&Confirm, window, cx)),
                        ),
                    )),
            )
    }
}
