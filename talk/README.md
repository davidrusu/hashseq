# talk/

The HashSeq talk. Edit the text, rebuild the deck.

- `slides/NN-name.md` — one slide per file, in filename order. Just text (see the format note at the top of `build.py`).
- `figures/*.svg` — the diagrams, referenced from slides as `{{fig:name}}`.
- `theme.html` — cream paper + serif (the HermitDB-talk look); `theme-report.html` — grey ground, system sans, eyebrows + progress bar (the privacy-threat-models look). Both share the tiny slide runtime (←/→ step through builds, N notes, O overview, F fullscreen, `?all=1` reveals every build).
- `build.py` — assembles everything into `hashseq-deck.html` (self-contained, open it in a browser).

```sh
python3 talk/build.py                 # → hashseq-deck.html
python3 talk/build.py --theme report  # → hashseq-deck-report.html
```
