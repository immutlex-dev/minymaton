function visibleFocusables(root: ParentNode): HTMLElement[] {
  const candidates = Array.from(root.querySelectorAll<HTMLElement>('[data-focusable="true"]'));
  return candidates.filter((el) => {
    if ((el as HTMLButtonElement | HTMLInputElement).disabled) return false;
    const style = window.getComputedStyle(el);
    if (style.display === 'none' || style.visibility === 'hidden') return false;
    if (el.offsetParent === null && style.position !== 'fixed') {
      return el.getClientRects().length > 0;
    }
    return true;
  });
}

function moveDirectional(
  items: HTMLElement[],
  current: HTMLElement | null,
  direction: 'up' | 'down' | 'left' | 'right',
): HTMLElement | null {
  if (items.length === 0) return null;
  if (!current || !items.includes(current)) {
    return direction === 'up' || direction === 'left' ? items[items.length - 1] : items[0];
  }

  const curRect = current.getBoundingClientRect();
  const curCx = curRect.left + curRect.width / 2;
  const curCy = curRect.top + curRect.height / 2;

  let best: HTMLElement | null = null;
  let bestScore = Number.POSITIVE_INFINITY;

  for (const item of items) {
    if (item === current) continue;
    const rect = item.getBoundingClientRect();
    const cx = rect.left + rect.width / 2;
    const cy = rect.top + rect.height / 2;
    const dx = cx - curCx;
    const dy = cy - curCy;

    let primary = 0;
    let secondary = 0;
    if (direction === 'down') {
      if (dy <= 4) continue;
      primary = dy;
      secondary = Math.abs(dx);
    } else if (direction === 'up') {
      if (dy >= -4) continue;
      primary = -dy;
      secondary = Math.abs(dx);
    } else if (direction === 'right') {
      if (dx <= 4 || Math.abs(dy) > Math.max(rect.height, curRect.height)) continue;
      primary = dx;
      secondary = Math.abs(dy);
    } else {
      if (dx >= -4 || Math.abs(dy) > Math.max(rect.height, curRect.height)) continue;
      primary = -dx;
      secondary = Math.abs(dy);
    }

    const score = primary + secondary * 2.2;
    if (score < bestScore) {
      bestScore = score;
      best = item;
    }
  }

  if (best) return best;
  const idx = items.indexOf(current);
  if (direction === 'down' || direction === 'right') {
    return items[(idx + 1) % items.length];
  }
  return items[(idx - 1 + items.length) % items.length];
}

export function installFocusNavigation(root: HTMLElement): () => void {
  const onKeyDown = (event: KeyboardEvent) => {
    const active = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    const isTextInput =
      active instanceof HTMLInputElement || active instanceof HTMLTextAreaElement;

    if (isTextInput) {
      if (event.key === 'Escape') {
        event.preventDefault();
        const items = visibleFocusables(root);
        const idx = items.indexOf(active);
        const next = items[idx + 1] || items[idx - 1] || items[0];
        next?.focus();
      }
      return;
    }

    let direction: 'up' | 'down' | 'left' | 'right' | null = null;
    if (event.key === 'ArrowDown') direction = 'down';
    else if (event.key === 'ArrowUp') direction = 'up';
    else if (event.key === 'ArrowRight') direction = 'right';
    else if (event.key === 'ArrowLeft') direction = 'left';

    if (direction) {
      const topbar = root.querySelector<HTMLElement>('.topbar');
      const vTop = topbar ? Math.ceil(topbar.getBoundingClientRect().bottom) + 4 : 8;
      const vBottom = window.innerHeight - 6;
      const vHeight = Math.max(120, vBottom - vTop);
      const step = Math.max(100, Math.floor(vHeight * 0.65));

      if ((direction === 'down' || direction === 'up') && active && active.closest('.scroll-area')) {
        const aRect = active.getBoundingClientRect();
        if (direction === 'down' && aRect.bottom > vBottom + 4) {
          event.preventDefault();
          window.scrollBy({ top: Math.min(step, aRect.bottom - vBottom + 10) });
          return;
        }
        if (direction === 'up' && aRect.top < vTop - 4) {
          event.preventDefault();
          window.scrollBy({ top: -Math.min(step, vTop - aRect.top + 10) });
          return;
        }
      }

      const items = visibleFocusables(root);
      const next = moveDirectional(items, active, direction);
      if (next) {
        event.preventDefault();
        next.focus({ preventScroll: true });
        const nRect = next.getBoundingClientRect();
        if (nRect.height > vHeight && (direction === 'down' || direction === 'up')) {
          const delta = direction === 'down' ? nRect.top - vTop : nRect.bottom - vBottom;
          if (Math.abs(delta) > 4) {
            window.scrollBy({ top: delta });
          }
        } else if (nRect.bottom > vBottom) {
          window.scrollBy({ top: nRect.bottom - vBottom + 8 });
        } else if (nRect.top < vTop) {
          window.scrollBy({ top: nRect.top - vTop - 8 });
        }
      }
      return;
    }

    if (event.key === 'Enter' && active && active.dataset.focusable === 'true') {
      if (active.tagName !== 'BUTTON' && active.tagName !== 'A') {
        event.preventDefault();
        active.click();
      }
    }
  };

  window.addEventListener('keydown', onKeyDown);
  return () => window.removeEventListener('keydown', onKeyDown);
}
