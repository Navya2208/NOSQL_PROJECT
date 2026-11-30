"""Assemble report.tex from the team's sections. Run: python3 build.py"""
import re
from pathlib import Path

P = Path(__file__).parent / "parts"
apr = (P / "aprajita.tex").read_text()
jat = (P / "jatin.tex").read_text()


def must_replace(text, old, new):
    assert text.count(old) == 1, f"expected once: {old[:60]!r}"
    return text.replace(old, new)


# ---- preamble (Aprajita's), plus graphics, plots and two helper macros
preamble = apr.split("\\begin{document}")[0]
preamble = must_replace(preamble, "\\usepackage{tikz}\n",
    "\\usepackage{tikz}\n\\usepackage[section]{placeins}\n\\usepackage{graphicx}\n\\usepackage{pgfplots}\n\\pgfplotsset{compat=1.18}\n")
preamble += r"""
% A value still to be filled in by the team (shown in red)
\newcommand{\fillme}[1]{\textcolor{red}{[#1]}}
% A screenshot: shows the image if figures/<file> exists, otherwise a placeholder box
\newcommand{\shot}[3][0.9\linewidth]{%
  \begin{figure}[!htbp]\centering
  \IfFileExists{figures/#2}{\fbox{\includegraphics[width=#1]{figures/#2}}}%
    {\fbox{\parbox{0.85\linewidth}{\centering\vspace{1.0cm}\textcolor{red}{Screenshot to add:} \texttt{figures/\detokenize{#2}}\vspace{1.0cm}}}}%
  \caption{#3}\end{figure}}
"""

# ---- Aprajita: shared tool and Pig
body = apr.split("\\begin{document}")[1].split("\\end{document}")[0]
title_end = body.index("\\end{center}") + len("\\end{center}")
body = body[title_end:]
shared, pig = body.split("%=====================================================================\n\\section{Pig Pipeline}")

shared = must_replace(shared, "\\section{Environment and Shared Tool}\n",
    "\\section{Environment and Shared Tool}\\label{sec:shared}\n\nOwner: Aprajita Agarwal.\n")
shared = must_replace(shared, "\\subsection{Environment and Setup}",
    "\\subsection{Development Environment and Setup}")
shared = must_replace(shared, "The measurements below were taken on this machine:",
    "Each member developed on their own machine. The shared tool and the Pig pipeline were built and first measured on this one; "
    "the final timings of all four pipelines come from one benchmark machine (Section~\\ref{sec:comparison}).")
shared = must_replace(shared,
    "\\code{pipelines/pig/} & \\code{parse.pig}, \\code{queries.pig}, \\code{Latin1TextLoader.java}, \\code{pipeline.py}, README and test \\\\",
    "\\code{pipelines/mongodb/} & \\code{pipeline.py} (aggregations), README and test \\\\\n"
    "\\code{pipelines/mapreduce/} & \\code{MapReduceJobs.java}, \\code{pipeline.py}, golden-sample generator, README \\\\\n"
    "\\code{pipelines/pig/} & \\code{parse.pig}, \\code{queries.pig}, \\code{Latin1TextLoader.java}, \\code{pipeline.py}, README and test \\\\\n"
    "\\code{pipelines/hive/} & \\code{parse.hql}, \\code{queries.hql}, \\code{Latin1LineSerDe.java} and JAR, \\code{pipeline.py}, setup guide \\\\\n"
    "\\code{benchmark/} & Benchmark script and the benchmark machine's setup \\\\\n"
    "\\code{evidence/} & Benchmark results and Hive validation screenshots \\\\")
pig = "%=====================================================================\n\\section{Pig Pipeline}\\label{sec:pig}\n\nOwner: Aprajita Agarwal.\n" + pig

# ---- Jatin: MapReduce (his sections become subsections)
jb = jat.split("\\begin{document}")[1].split("\\end{document}")[0]
jb = jb[jb.index("\\end{center}") + len("\\end{center}"):]
jb = re.sub(r"\\section\{", r"\\subsection{", jb)
jb = must_replace(jb, "the post-correction sample and targeted regression checks\nbelow passed against the reference.",
    "the post-correction sample and targeted regression checks\nbelow passed against the reference. After the corrections, the pipeline was run "
    "three more times on the full data on the benchmark machine and was identical to the reference and to MongoDB every time "
    "(Section~\\ref{sec:comparison}).")
jb = must_replace(jb, "\\begin{tikzpicture}[", "\\resizebox{\\linewidth}{!}{\\begin{tikzpicture}[")
jb = must_replace(jb, "\\end{tikzpicture}\n\\caption{MapReduce data flow", "\\end{tikzpicture}}\n\\caption{MapReduce data flow")
mapreduce = ("%=====================================================================\n"
             "\\section{MapReduce Pipeline}\\label{sec:mapreduce}\n\nOwner: Muppana Jatin.\n" + jb)

title = r"""
\begin{center}
{\Large\bfseries NoSQL Systems End-Semester Project}\\[4pt]
{\large\bfseries Multi-Pipeline ETL and Reporting Framework for Web Server Log Analytics}\\[8pt]
Aprajita Agarwal (BT2024258), Navya Sharma (BT2024237),\\
Muppana Jatin (BT2024127), Saravanan S B (BT2024254)\\[4pt]
DAS 839 NoSQL Systems
\end{center}
"""

parts = [title, (P / "overview.tex").read_text(), shared, (P / "mongodb.tex").read_text(), mapreduce, pig,
         (P / "hive.tex").read_text(), (P / "comparison.tex").read_text(), (P / "appendix.tex").read_text()]
out = preamble + "\\begin{document}\n" + "\n".join(parts) + "\n\\end{document}\n"
(Path(__file__).parent / "report.tex").write_text(out)
print("report.tex written:", len(out.splitlines()), "lines")
