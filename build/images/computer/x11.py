"""Local X11 capture and XTEST input. No shell command or arbitrary window IDs."""

import asyncio
import io
import subprocess
import time

from PIL import Image
from Xlib import X, XK, display, error, protocol
from Xlib.ext import xtest

from protocol import BUTTONS, SCREEN, Invalid, require

MODIFIERS = {"ctrl": "Control_L", "shift": "Shift_L", "super": "Super_L", "alt": "Alt_L"}


def capture(geometry):
    # Dedicated connection in the capture worker keeps PNG encoding off the input loop.
    start = time.monotonic()
    server = display.Display()
    try:
        root = server.screen().root
        area = root.get_image(*geometry.region, X.ZPixmap, 0xFFFFFFFF)
        image = Image.frombytes("RGB", (geometry.width, geometry.height), area.data, "raw", "BGRX")
    finally:
        server.close()
    captured = time.monotonic()
    if image.size != geometry.size:
        image = image.resize(geometry.size, Image.Resampling.BILINEAR)
    buf = io.BytesIO()
    image.save(buf, format="PNG", compress_level=1)
    cost = {
        "captureMs": round((captured - start) * 1000, 2),
        "encodeMs": round((time.monotonic() - captured) * 1000, 2),
    }
    return buf.getvalue(), cost


class Screen:
    def __init__(self):
        self.server = display.Display()
        self.root = self.server.screen().root
        self.clipboard = None
        self.held = set()
        require(self.server.has_extension("XTEST"), "xtest_missing")
        size = self.root.get_geometry()
        require((size.width, size.height) == SCREEN, "unexpected_display")

    def property(self, name):
        prop = self.root.get_full_property(self.server.intern_atom(name), X.AnyPropertyType)
        return prop.value if prop is not None else []

    def active(self):
        ids = self.property("_NET_ACTIVE_WINDOW")
        return int(ids[0]) if len(ids) else 0

    def windows(self):
        refs = {}
        for window_id in self.property("_NET_CLIENT_LIST_STACKING")[-64:]:
            try:
                window = self.server.create_resource_object("window", int(window_id))
                names = window.get_wm_class()
                if names:
                    refs[f"w{len(refs)}"] = (int(window_id), str(names[-1])[:64])
            except error.BadWindow:
                continue
        return refs

    async def activate(self, refs, ref):
        require(ref in refs, "invalid_ref")
        target, name = refs[ref]
        require((target, name) in self.windows().values(), "window_closed")
        event = protocol.event.ClientMessage(
            window=target,
            client_type=self.server.intern_atom("_NET_ACTIVE_WINDOW"),
            data=(32, [2, X.CurrentTime, 0, 0, 0]),
        )
        self.root.send_event(event, event_mask=X.SubstructureRedirectMask | X.SubstructureNotifyMask)
        self.server.sync()
        for _ in range(20):
            if self.active() == target:
                return
            await asyncio.sleep(0.01)
        raise Invalid("focus_not_observed")

    def move(self, point):
        xtest.fake_input(self.server, X.MotionNotify, x=point[0], y=point[1])
        self.server.sync()
        pos = self.root.query_pointer()
        require((pos.root_x, pos.root_y) == point, "pointer_not_observed")

    def button(self, code, pressed):
        xtest.fake_input(self.server, X.ButtonPress if pressed else X.ButtonRelease, code)
        if pressed:
            self.held.add(code)
        else:
            self.held.discard(code)
        self.server.flush()

    def release(self):
        for code in list(self.held):
            self.button(code, False)
        self.server.sync()

    def chord(self, key):
        names = key.split("+")
        symbols = [MODIFIERS[mod] for mod in names[:-1]] + [names[-1]]
        keysyms = [XK.string_to_keysym(sym) for sym in symbols]
        require(all(keysyms), "unsupported_key")
        codes = [self.server.keysym_to_keycode(sym) for sym in keysyms]
        require(all(codes), "unsupported_key")
        pressed = []
        try:
            for code in codes:
                xtest.fake_input(self.server, X.KeyPress, code)
                pressed.append(code)
        finally:
            for code in reversed(pressed):
                xtest.fake_input(self.server, X.KeyRelease, code)
            self.server.sync()

    def clear_clipboard(self):
        if self.clipboard is not None:
            if self.clipboard.poll() is None:
                self.clipboard.terminate()
                self.clipboard.wait(timeout=1)
            self.clipboard = None

    async def paste(self, text, focus):
        self.clear_clipboard()
        clip = self.server.intern_atom("CLIPBOARD")
        previous = self.server.get_selection_owner(clip)
        self.clipboard = subprocess.Popen(
            ["/usr/bin/xclip", "-selection", "clipboard", "-in", "-quiet"],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.clipboard.stdin.write(text.encode())
        self.clipboard.stdin.close()
        for _ in range(50):
            await asyncio.sleep(0.01)
            if self.server.get_selection_owner(clip) not in (previous, X.NONE):
                require(self.active() == focus and focus, "focus_changed")
                self.chord("ctrl+v")
                await asyncio.sleep(0.06)
                return
        raise Invalid("clipboard_unavailable")

    async def pointer(self, area, step):
        point = area.point(step["x"], step["y"])
        self.move(point)
        if step["type"] == "move":
            return {"effect": "observed", "pointer": point}
        if step["type"] == "drag":
            target = area.point(step["toX"], step["toY"])
            self.button(1, True)
            try:
                for index in range(1, 13):
                    await asyncio.sleep(step.get("ms", 200) / 12000)
                    self.move(tuple(a + (b - a) * index // 12 for a, b in zip(point, target)))
            finally:
                self.release()
            point = target
        else:
            if step["type"] == "scroll":
                code, count = (5 if step["delta"] > 0 else 4), abs(step["delta"])
            else:
                code, count = BUTTONS[step.get("button", "left")], step.get("count", 1)
            for index in range(count):
                # X timestamps have millisecond resolution. Two clicks in the
                # same tick can be classified as independent single clicks.
                if index and step["type"] == "click":
                    await asyncio.sleep(0.055)
                self.button(code, True)
                self.button(code, False)
            self.server.sync()
        # XSync only confirms server processing. Give a window two refresh
        # cycles to consume the release before the next step warps the pointer.
        if step["type"] in ("drag", "click"):
            await asyncio.sleep(0.04)
        return {"effect": "injected", "pointer": point}

    async def step(self, frame, step):
        kind = step["type"]
        require(frame.focus == self.active(), "focus_changed")
        if kind == "activate":
            await self.activate(frame.refs, step["ref"])
            return {"effect": "observed"}
        if kind == "wait":
            await asyncio.sleep(step["ms"] / 1000)
            return {"effect": "observed"}
        if kind == "type":
            await self.paste(step["text"], frame.focus)
        elif kind == "key":
            require(frame.focus, "no_focus")
            self.chord(step["key"])
        else:
            return await self.pointer(frame.geometry, step)
        return {"effect": "injected"}
