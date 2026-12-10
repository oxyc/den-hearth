# Third-party notices and source offer

The den-hearth image carries programs that are not part of den-hearth and are not MIT-licensed. They are
separate programs that den-hearth starts as child processes; none is linked into the `den-hearth` binary, so
this repository's MIT licence is unchanged. This directory is copied into the image at
`/usr/share/doc/den-hearth/THIRD-PARTY-NOTICES/`, with the licence texts in `licenses/`.

## GPL and LGPL components

| Program | In the image as | Licence | Version built | Source |
|---|---|---|---|---|
| FFmpeg, general build (Reel, Subtitles): configured with `--enable-gpl` | `/usr/local/bin/ffmpeg`, `/usr/local/bin/ffprobe` | GPL-2.0-or-later (`licenses/GPL-2.0.txt`; the GPL-3.0 text is also included, as FFmpeg's own sources carry both) | 9.0.1 | https://ffmpeg.org/releases/ffmpeg-9.0.1.tar.xz (SHA-256 `cf38e0e28c7e5605942c4a77755349b0145804a397af37eb1fb4c77cb237f635`) |
| FFmpeg, Remux build: configured with `--enable-version3`, no `--enable-gpl` | `/usr/local/bin/ffmpeg-remux` | LGPL-3.0-or-later (`licenses/LGPL-3.0.txt`) | 9.0.1 | the same tarball |
| alass (subtitle aligner) | `/usr/local/bin/alass` | GPL-3.0 (`licenses/GPL-3.0.txt`) | `alass-cli` 2.0.0 | https://crates.io/crates/alass-cli/2.0.0, repository https://github.com/kaegi/alass |
| GPAC (`MP4Box`, `libgpac`) | `/usr/local/bin/MP4Box`, `/usr/local/lib/libgpac.so.12.*` | LGPL-2.1-or-later (`licenses/LGPL-2.1.txt`) | `v2.4.0`, commit `5d70253ac94e5840be7b86054131dd753af63cc7` | https://github.com/gpac/gpac/tree/v2.4.0 |

The versions above are the ones pinned by the `Dockerfile` of the release the image was built from
(`FFMPEG_VERSION`, `ALASS_VERSION`, `GPAC_VERSION`, `GPAC_COMMIT`). The exact configure options of both FFmpeg
builds are in the `ffmpeg-general` and `ffmpeg` stages of that `Dockerfile`, which is the build script for the
binaries. The image's `org.opencontainers.image.revision` label names the commit of this repository it was
built from, so `https://github.com/oxyc/den-hearth/blob/<revision>/Dockerfile` is the `Dockerfile` of that
image.

No upstream source has been modified: each is built from the unmodified upstream release named above.

## Written offer of source

For at least three years after a release of the image is published, and for as long as we offer that release,
we will give anyone who received it the complete corresponding source of the GPL and LGPL programs above, on a
medium customarily used for software interchange, for no more than the cost of doing so. Ask by opening an
issue at https://github.com/oxyc/den-hearth/issues naming the image version (`/den-version` in the image, or
its tag). The upstream locations in the table already hold exactly that source, and they are the way to get it
fastest.

To replace an LGPL library or program with a modified one, rebuild the image from the `Dockerfile`: FFmpeg
and GPAC are built from source there, and a changed tarball or tag is one `ARG` away.

## Other programs in the image

| Program | Licence | Notes |
|---|---|---|
| `intel-media-va-driver-non-free` (Intel's VAAPI driver) | Intel's licence and MIT components, as Debian's `non-free` package states | Installed from Debian by `apt`; its copyright file is at `/usr/share/doc/intel-media-va-driver-non-free/copyright`. |
| yt-dlp | Unlicense | Pinned zipapp, `YTDLP_VERSION` in the `Dockerfile` |
| deno | MIT | Pinned release, `DENO_VERSION` in the `Dockerfile` |
| Debian base image and apt packages (OpenSSL, libva, zlib, Python 3, glibc, ...) | each package's own licence | Licences are in `/usr/share/doc/<package>/copyright`; source for any of them is `apt-get source <package>` against Debian trixie |
