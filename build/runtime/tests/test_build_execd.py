"""Exercise the adx-execd static-PIE build wrapper without a Rust toolchain."""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
BUILD = ROOT / "build/runtime/build-execd.sh"
LINKER = ROOT / "build/runtime/execd-linker.sh"

GOOD_ELF = """\
ELF Header:
  Type:                              DYN (Shared object file)
Program Headers:
  GNU_RELRO      0x0610a8 0x00000000000710a8 0x00000000000710a8 0x001f58 0x001f58 R   0x1
Dynamic section:
 0x000000000000001e (FLAGS)              BIND_NOW
 0x000000006ffffffb (FLAGS_1)            Flags: NOW PIE
"""


def write_executable(path, body):
    path.write_text("#!/usr/bin/env bash\n" + body)
    path.chmod(0o755)


class BuildExecdTests(unittest.TestCase):
    def build(self, target, elf=GOOD_ELF):
        temp = Path(tempfile.mkdtemp(prefix="adx-execd-test-"))
        self.addCleanup(subprocess.run, ["rm", "-rf", str(temp)], check=True)
        tools = temp / "tools"
        tools.mkdir()
        args_file = temp / "cargo-args"
        readelf_file = temp / "readelf.txt"
        readelf_file.write_text(elf)
        write_executable(
            tools / "cargo",
            """\
printf '%s\\n' "$@" > "$CARGO_ARGS_FILE"
mkdir -p "$CARGO_TARGET_DIR/$FAKE_CARGO_TARGET/release"
printf 'execd-fixture' > "$CARGO_TARGET_DIR/$FAKE_CARGO_TARGET/release/adx-execd"
""",
        )
        write_executable(tools / "readelf", 'cat "$FAKE_READELF_OUTPUT"\n')
        env = dict(
            os.environ,
            PATH=str(tools) + os.pathsep + os.environ["PATH"],
            CARGO_TARGET_DIR=str(temp / "target"),
            CARGO_ARGS_FILE=str(args_file),
            FAKE_CARGO_TARGET=target,
            FAKE_READELF_OUTPUT=str(readelf_file),
        )
        output = temp / "out" / "adx-execd"
        output.parent.mkdir()
        result = subprocess.run(
            [os.environ.get("BASH", "/bin/bash"), str(BUILD), target, "4", str(output)],
            cwd=temp,
            env=env,
            capture_output=True,
            text=True,
        )
        return result, args_file, output

    def test_aarch64_uses_pic_full_relro_and_linker_override(self):
        result, args_file, output = self.build("aarch64-unknown-linux-musl")
        self.assertEqual(result.returncode, 0, result.stderr)
        args = args_file.read_text().splitlines()
        self.assertEqual(args[0], "rustc")
        self.assertEqual(args[args.index("--target") + 1], "aarch64-unknown-linux-musl")
        self.assertIn("relocation-model=pic", args)
        self.assertIn("relro-level=full", args)
        self.assertIn(f"linker={ROOT}/build/runtime/execd-linker.sh", args)
        self.assertIn("linker-flavor=gcc", args)
        self.assertEqual(output.read_bytes(), b"execd-fixture")

    def test_x86_64_keeps_original_cargo_build_command(self):
        result, args_file, output = self.build("x86_64-unknown-linux-musl")
        self.assertEqual(result.returncode, 0, result.stderr)
        args = args_file.read_text().splitlines()
        self.assertEqual(args[0], "build")
        self.assertEqual(args[args.index("--target") + 1], "x86_64-unknown-linux-musl")
        self.assertNotIn("relocation-model=pic", args)
        self.assertNotIn("relro-level=full", args)
        self.assertFalse(any(arg.startswith("linker=") for arg in args))
        self.assertNotIn("linker-flavor=gcc", args)
        self.assertEqual(output.read_bytes(), b"execd-fixture")

    def test_bad_elf_properties_fail_before_copy(self):
        cases = {
            "exec": GOOD_ELF.replace("DYN (Shared object file)", "EXEC (Executable file)"),
            "no-relro": GOOD_ELF.replace("GNU_RELRO", "NOTE"),
            "no-bind-now": GOOD_ELF.replace("BIND_NOW", "NOP"),
            "no-pie": GOOD_ELF.replace("Flags: NOW PIE", "Flags: NOW"),
            "interp": GOOD_ELF + "  INTERP 0x0000000000000270\n",
            "needed": GOOD_ELF + " 0x0000000000000001 (NEEDED) Shared library: [libc.so.6]\n",
        }
        for name, elf in cases.items():
            with self.subTest(case=name):
                result, _, output = self.build("aarch64-unknown-linux-musl", elf=elf)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Expected static PIE", result.stderr)
                self.assertFalse(output.exists())


class ExecdLinkerTests(unittest.TestCase):
    def run_linker(self, args, temp):
        tools = temp / "tools"
        tools.mkdir(exist_ok=True)
        args_file = temp / "cc-args"
        write_executable(tools / "cc", "printf '%s\\n' \"$@\" > \"$FAKE_CC_ARGS_FILE\"\n")
        env = dict(os.environ, PATH=str(tools) + os.pathsep + os.environ["PATH"],
                   FAKE_CC_ARGS_FILE=str(args_file))
        result = subprocess.run(
            [str(LINKER), *args], env=env, capture_output=True, text=True
        )
        return result, args_file

    def test_aarch64_startup_uses_rcrt1_and_static_pie(self):
        with tempfile.TemporaryDirectory() as value:
            temp = Path(value)
            crt = temp / "crt1.o"
            crt.write_bytes(b"crt")
            (temp / "rcrt1.o").write_bytes(b"rcrt")
            result, args_file = self.run_linker(
                [str(crt), "-static", "-pie", "-Wl,--gc-sections", "-o", "a.out"], temp
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            args = args_file.read_text().splitlines()
            self.assertEqual(args[0], str(temp / "rcrt1.o"))
            self.assertNotIn("-static", args)
            self.assertNotIn("-pie", args)
            self.assertEqual(args[-1], "-static-pie")

    def test_missing_startup_object_fails_closed(self):
        with tempfile.TemporaryDirectory() as value:
            temp = Path(value)
            result, args_file = self.run_linker(["-static", "main.o"], temp)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("Expected explicit musl startup object", result.stderr)
            self.assertFalse(args_file.exists())


if __name__ == "__main__":
    unittest.main()
