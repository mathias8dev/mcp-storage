import { Dialog, Heading, Modal, ModalOverlay } from "react-aria-components";

type Key = { key: string; mod?: boolean; shift?: boolean; alt?: boolean };

type Shortcut = {
  label: string;
  keys: Key[];
};

export const shortcuts = {
  rename: { label: "Rename", keys: [{ key: "F2" }] },
  copy: { label: "Copy", keys: [{ key: "c", mod: true }] },
  cut: { label: "Cut", keys: [{ key: "x", mod: true }] },
  paste: { label: "Paste", keys: [{ key: "v", mod: true }] },
  trash: { label: "Move to trash", keys: [{ key: "Delete" }, { key: "Backspace", mod: true }] },
  selectAll: { label: "Select items on loaded pages", keys: [{ key: "a", mod: true }] },
  newFolder: { label: "New folder", keys: [{ key: "n", alt: true, shift: true }] },
  search: { label: "Find files", keys: [{ key: "f", mod: true }] },
  refresh: { label: "Refresh folder", keys: [{ key: "F5" }] },
  up: { label: "Parent folder", keys: [{ key: "ArrowUp", alt: true }] },
  context: { label: "Open context menu", keys: [{ key: "F10", shift: true }, { key: "ContextMenu" }] },
  escape: { label: "Clear selection or close a prompt", keys: [{ key: "Escape" }] },
  help: { label: "Show keyboard shortcuts", keys: [{ key: "?", shift: true }] },
} satisfies Record<string, Shortcut>;

export type ShortcutId = keyof typeof shortcuts;

function printKey(combo: Key) {
  const modifier = /Mac|iPhone|iPad/.test(navigator.platform) ? "⌘" : "Ctrl";
  const key = { ArrowUp: "↑", ContextMenu: "Menu", Escape: "Esc" }[combo.key] ?? combo.key.toUpperCase();
  return [combo.mod && modifier, combo.alt && "Alt", combo.shift && combo.key !== "?" && "Shift", key]
    .filter(Boolean).join("+");
}

export function shortcutLabel(id: ShortcutId) {
  return shortcuts[id].keys.map(printKey).join(" / ");
}

export function match(event: KeyboardEvent, id: ShortcutId) {
  return shortcuts[id].keys.some((combo: Key) =>
    (event.key.toLowerCase() === combo.key.toLowerCase() ||
      (combo.alt && combo.key.length === 1 && event.code === "Key" + combo.key.toUpperCase())) &&
    (event.ctrlKey || event.metaKey) === Boolean(combo.mod) &&
    event.altKey === Boolean(combo.alt) &&
    (combo.key === "?" || event.shiftKey === Boolean(combo.shift)),
  );
}

export function ShortcutHelp({ open, onOpenChange }: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  return <ModalOverlay className="shortcut-overlay" isOpen={open} onOpenChange={onOpenChange} isDismissable>
    <Modal className="shortcut-modal">
      <Dialog className="shortcut-dialog">
        {({ close }) => <>
          <div className="panel-title">
            <Heading slot="title">Keyboard shortcuts</Heading>
            <button type="button" aria-label="Close keyboard shortcuts" onClick={close}>×</button>
          </div>
          <dl className="shortcut-list">
            {(Object.keys(shortcuts) as ShortcutId[]).map(id => <div key={id}>
              <dt>{shortcuts[id].label}</dt>
              <dd><kbd>{shortcutLabel(id)}</kbd></dd>
            </div>)}
          </dl>
        </>}
      </Dialog>
    </Modal>
  </ModalOverlay>;
}
