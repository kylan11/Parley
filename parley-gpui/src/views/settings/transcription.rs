use gpui_kit::component::{
    setting::{SettingField, SettingGroup, SettingItem, SettingPage},
    Icon,
};
use gpui_kit::*;

use super::state::SettingsCache;
use super::SettingsView;

pub fn page(view: &Entity<SettingsView>, cx: &mut Context<SettingsView>) -> SettingPage {
    SettingPage::new("Transcription")
        .icon(Icon::new(gpui_kit::assets::IconName::Mic))
        .group(
            SettingGroup::new()
                .title("T3 Code")
                .description("Meeting audio uses the local voice model selected in T3 Code. Keep T3 Code running during calls.")
                .item(language_item(view)),
        )
        .group(super::glossary::group(view, cx))
}

fn language_item(view: &Entity<SettingsView>) -> SettingItem {
    let options: Vec<(SharedString, SharedString)> = parley_core::languages::WHISPER_LANGUAGES
        .iter()
        .map(|(code, name)| (SharedString::from(*code), SharedString::from(*name)))
        .collect();
    let view = view.clone();
    SettingItem::new(
        "Manual recording language",
        SettingField::scrollable_dropdown(
            options,
            |cx: &App| {
                SharedString::from(parley_core::languages::normalize(
                    &SettingsCache::global(cx).ui_str("primaryLanguage"),
                ))
            },
            move |val: SharedString, cx: &mut App| {
                parley_core::utils::apply_language_preference(Some(val.as_ref()));
                super::state::save_ui_field(
                    cx,
                    &view,
                    "primaryLanguage",
                    serde_json::Value::String(val.to_string()),
                );
            },
        ),
    )
    .description("Detected calls default to Italian. Choose English in the notification for a single call.")
}
