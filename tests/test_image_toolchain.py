"""The image builder compiles on the same Rust toolchain `just check` runs."""

from __future__ import annotations

import unittest

from scripts import check_image_toolchain

DIGEST = "391b75c3f92c9be38199a8c5b93a4e05394f1b33e288aac99f327706f918a578"
TOOLCHAIN = '[toolchain]\nchannel = "1.100.1"\ncomponents = ["rustfmt", "clippy", "llvm-tools-preview"]\n'
VERIFY = 'COPY rust-toolchain.toml /tmp/rust-toolchain.toml\nRUN have="$(rustc --version | cut -d " " -f 2)"\n'


def dockerfile(builder: str = f"rust:1.100.1-slim@sha256:{DIGEST}") -> str:
    return f"FROM {builder} AS builder\n{VERIFY}\nFROM debian:13-slim@sha256:{'0' * 64}\n"


class ImageToolchainCheckTests(unittest.TestCase):
    def test_consistent_build_passes(self) -> None:
        self.assertEqual(check_image_toolchain.violations(dockerfile(), TOOLCHAIN), [])

    def test_rejects_builder_on_another_rust(self) -> None:
        # The defect: the image compiled on rust:1.100 while the checks ran on 1.98.0.
        old = TOOLCHAIN.replace("1.100.1", "1.98.0")
        problems = check_image_toolchain.violations(dockerfile(f"rust:1.100-slim@sha256:{DIGEST}"), old)
        self.assertEqual(len(problems), 1)
        self.assertIn("rust:1.100 but rust-toolchain.toml pins 1.98.0", problems[0])
        # A minor-only tag is not the exact channel, even when it may resolve to it.
        self.assertTrue(check_image_toolchain.violations(dockerfile(f"rust:1.100-slim@sha256:{DIGEST}"), TOOLCHAIN))

    def test_rejects_unpinned_builder_and_floating_channel(self) -> None:
        self.assertIn(
            "the Dockerfile builder image must be pinned by sha256 digest",
            check_image_toolchain.violations(dockerfile("rust:1.100.1-slim"), TOOLCHAIN),
        )
        floating = TOOLCHAIN.replace('"1.100.1"', '"stable"')
        self.assertTrue(any("exact x.y.z" in p for p in check_image_toolchain.violations(dockerfile(), floating)))

    def test_rejects_dockerfile_that_does_not_copy_the_toolchain_file(self) -> None:
        problems = check_image_toolchain.violations(dockerfile().replace(VERIFY, ""), TOOLCHAIN)
        self.assertEqual(len(problems), 1)
        self.assertIn("copy rust-toolchain.toml", problems[0])

    def test_repository_is_consistent(self) -> None:
        self.assertEqual(check_image_toolchain.main(), 0)


if __name__ == "__main__":
    unittest.main()
