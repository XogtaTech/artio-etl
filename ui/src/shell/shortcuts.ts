/** Native text editing always owns undo, including nested rich-text elements. */
export const isTextEditing = (target: EventTarget | null): boolean =>
  target instanceof Element && !!target.closest('input, textarea, select, [contenteditable]:not([contenteditable="false"]), [role="textbox"]')