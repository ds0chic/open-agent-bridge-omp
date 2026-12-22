// Loaded only when Herdr has no native `herdr-ui` module (the official binary): its own
// modules resolve first, a mod's files last. Tabs work; cross-tab pane drops do not.
import { div } from "gpui-kit";

// Absolute, so the empty marker takes no gap in the tab's row.
export const PaneDropTab = () => div().absolute();
export const PaneDropBlank = () => div().absolute();
