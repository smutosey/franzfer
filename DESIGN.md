# Franzfer · Gregor

[Franzfer 0.1.0](README.md) · [Project roadmap](ROADMAP.md)

![Franzfer cover, beetle mark, wordmark and color palette](brand/identity.png)

## Voice

**Moves files. Travels light.** Use this line on the cover, link preview and postmark. The first sentence names the job. The second gives Gregor, our mail beetle, a little personality.

**Low-memory file transfer over Kafka** is the technical description for [0.1.0](Cargo.toml). Pair [memory figures](README.md#memory-use) with the workload, client role and storage settings that produced them. Keep experimental transport options in their own section.

[Compare four lines on the cover](brand/concepts/taglines.png)

## The mark

Franzfer blends *Franz* and *transfer*. Gregor’s wings form an envelope. The diagonal cuts trace the flap and the vertical gap separates the wings. The [stamp](brand/stamp.svg) carries the protocol identifier [KFTP/1](protocol/README.md) in place of a postage value. The lines behind it fan out like a file reaching multiple subscribers.

## Assets

| Use | Files |
|---|---|
| Repository cover | [SVG](brand/cover.svg) · [Compact SVG](brand/cover-compact.svg) · [PNG](brand/cover.png) |
| Link preview | [PNG 1280 × 640](brand/social-preview.png) · [SVG](brand/social-preview.svg) |
| Avatar | [PNG 1024 × 1024](brand/avatar.png) · [SVG](brand/avatar.svg) |
| Transparent mark | [Blackberry](brand/mark.svg) · [Ivory](brand/mark-light.svg) · [Current color](brand/mark-mono.svg) · [PNG](brand/mark.png) |
| Horizontal logo | [Light background](brand/franzfer.svg) · [Dark background](brand/franzfer-light.svg) · [Wordmark](brand/wordmark.svg) |
| Browser tab and desktop icon | [Adaptive favicon](brand/favicon.svg) · [Windows ICO](brand/franzfer.ico) |
| Documentation and print | [Delivery diagram](brand/route.svg) · [Vertical diagram](brand/route-compact.svg) · [Stamp](brand/stamp.svg) · [Postmark](brand/postmark.svg) |

The [README](README.md) requests the compact cover on narrow screens. Its [Kafka diagram](docs/images/kafka.gif) includes a [static alternative](docs/images/kafka.svg) for readers who prefer reduced motion. For GitHub link previews, use [the social preview](brand/social-preview.png) and [GitHub’s repository settings guide](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/customizing-your-repositorys-social-media-preview).

## Sizing and placement

- **16–24 px.** Use the simplified favicon. The gap between the wings is wider at small sizes. The ICO includes 16, 24, 32, 48, 64, 128 and 256 px versions.
- **32 px and up.** Keep Gregor upright. Leave a quarter of the mark’s width clear on each side. Use the avatar for a circular crop.
- **Horizontal logo.** Use the supplied artwork at 160 px or wider. Below that width, show Gregor alone.
- **Cover art.** Tilt the entire stamp as one piece. Keep the mark and lettering aligned inside it. Reserve the perforations, waves and postmark for large illustrations.

## Color and type

| Color | HEX | Use |
|---|---|---|
| Midnight plum | `#260E2B` | Cover background and primary text on paper |
| Blackberry | `#97156C` | Mark, stamp ink and accents on light backgrounds |
| Orchid | `#F19CDA` | Mark and captions on dark backgrounds |
| Ivory | `#FFF5E7` | Wordmark and reversed symbol on blackberry |
| Paper | `#F9F5F0` | Diagrams and work surfaces |

Blackberry on paper has a contrast ratio of **7.33∶1**, orchid on midnight plum **8.90∶1**, and ivory on blackberry **7.37∶1**. The ratios use the listed colors and the [WCAG 2.2 formula](https://www.w3.org/TR/WCAG22/#dfn-contrast-ratio) `(Llighter + 0.05) / (Ldarker + 0.05)`.

The wordmark uses [Fraunces](https://github.com/google/fonts/tree/main/ofl/fraunces) with custom spacing. Captions and diagrams use [Inter](https://github.com/google/fonts/tree/main/ofl/inter). The SVGs contain letter outlines and require no installed fonts. See the [Fraunces](brand/OFL-fraunces.txt) and [Inter](brand/OFL-inter.txt) licenses.

## Three concepts

![Three marks at full size and reduced sizes on light and dark backgrounds](brand/concepts/comparison.png)

**[Gregor](brand/concepts/gregor.svg)** is the primary mark. The antennae and envelope fold survive in a single color. Together they connect the Kafka reference to file delivery.

**[Express](brand/concepts/express.svg)** builds an F from three strips. It reads quickly at small sizes, though its silhouette could fit many delivery services.

**[Franz Folder](brand/concepts/franz-folder.svg)** puts a postman’s mustache on a folder. Save it for stickers and playful release notes. The mustache loses definition at small sizes.

## Relationship to Ariadne

Franzfer shares [Ariadne’s](https://github.com/smutosey/ariadne/blob/main/DESIGN.md) warm paper, dark plum, Inter and self-contained assets. Blackberry ink, a serif wordmark and postal graphics give Franzfer its own identity.
