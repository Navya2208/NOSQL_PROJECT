# Final report

- `report.pdf`: the compiled report.
- `report.tex`: the combined LaTeX source. It is generated, so edit the parts, not this file.
- `parts/`: each person's section. `aprajita.tex` and `jatin.tex` are their original files; `overview.tex`, `mongodb.tex`, `hive.tex` (from Saravanan's PDF), `comparison.tex` and `appendix.tex` are the rest.
- `figures/`: screenshots. A missing screenshot shows as a red placeholder box in the PDF, naming the file to add.

Rebuild after any change:

    python3 build.py
    pdflatex report.tex && pdflatex report.tex

Values still to fill in are shown in red in the PDF (search the parts for `\fillme`).
