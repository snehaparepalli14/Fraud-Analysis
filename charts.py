"""Small, dependency-free SVG charts generated from each run's actual data."""
from html import escape
import math
import numpy as np

COLORS = ["#167d9a", "#e76f51", "#7759a8", "#42966b", "#bf8624"]


def frame(title, subtitle, content):
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 960 520" role="img">'
            f'<title>{escape(title)}</title><rect width="960" height="520" fill="#ffffff"/>'
            '<style>text{font-family:Arial,sans-serif;fill:#24334a} .tick{font-size:13px}</style>'
            f'<text x="32" y="36" font-size="23" font-weight="bold">{escape(title)}</text>'
            f'<text x="32" y="61" font-size="13">{escape(subtitle)}</text>{content}</svg>').encode()


def bars(title, labels, values, subtitle, y_label):
    maximum = max(max(values, default=0), 0.001) * 1.18
    content = '<path d="M90 90V410H930" fill="none" stroke="#a1adbd"/>'
    for index in range(5):
        y = 410 - index * 80
        value = maximum * index / 4
        tick = f"{value:,.0f}" if maximum >= 10000 else f"{value:.3g}"
        content += f'<text x="80" y="{y+4}" text-anchor="end" class="tick">{tick}</text>'
    width = 820 / max(len(values), 1)
    for index, (label, value) in enumerate(zip(labels, values)):
        height = 320 * value / maximum
        x = 100 + index * width
        display = f"{value:,.0f}" if abs(value) >= 10000 else f"{value:.4g}"
        content += (f'<rect x="{x:.2f}" y="{410-height:.2f}" width="{width*.70:.2f}" '
                    f'height="{height:.2f}" fill="{COLORS[index % len(COLORS)]}"/>'
                    f'<text x="{x+width*.35:.2f}" y="{400-height:.2f}" text-anchor="middle" class="tick">{display}</text>'
                    f'<text transform="translate({x+width*.35:.2f},430) rotate(25)" class="tick">{escape(str(label))}</text>')
    content += f'<text transform="translate(22,300) rotate(-90)" font-size="14">{escape(y_label)}</text>'
    return frame(title, subtitle, content)


def amount_histogram(df, run_id):
    edges = np.linspace(0, math.log1p(float(df.Amount.max())), 16)
    content = '<path d="M90 90V410H930" fill="none" stroke="#a1adbd"/>'
    values = []
    for cls in [0, 1]:
        counts, _ = np.histogram(np.log1p(df.loc[df.Class == cls, "Amount"]), bins=edges)
        values.append(counts / max(counts.sum(), 1) * 100)
    maximum = max(float(v.max()) for v in values) * 1.1 or 1
    width = 820 / 15
    for cls, fractions in enumerate(values):
        for i, fraction in enumerate(fractions):
            height = float(fraction) / maximum * 300
            content += f'<rect x="{95+i*width+cls*width*.4:.2f}" y="{410-height:.2f}" width="{width*.38:.2f}" height="{height:.2f}" fill="{COLORS[cls]}"/>'
    for i in range(5):
        content += f'<text x="80" y="{414-i*75}" text-anchor="end" class="tick">{maximum*i/4:.1f}%</text>'
    for i in range(0, 16, 3):
        content += f'<text x="{95+i*width:.2f}" y="435" class="tick">{edges[i]:.1f}</text>'
    content += ('<text x="320" y="472" font-size="15">log(1 + transaction amount)</text>'
                '<text x="100" y="110" fill="#167d9a">Blue: legitimate; orange: fraud</text>'
                '<text transform="translate(22,340) rotate(-90)" font-size="14">Percentage within each class</text>')
    return frame("Transaction amount distribution", run_id + " | Each class sums to 100%; logarithmic amount transform", content)


def scatter(df, run_id):
    # Sampling only limits rendering size; aggregate metrics always use all rows.
    points = df.groupby("Class", group_keys=False).sample(frac=1, random_state=119)
    points = points.groupby("Class", group_keys=False).head(700)
    xmin, xmax = float(df.V14.min()), float(df.V14.max())
    ymin, ymax = float(df.V17.min()), float(df.V17.max())
    content = '<path d="M90 90V410H930" fill="none" stroke="#a1adbd"/>'
    for row in points.itertuples():
        x = 100 + (row.V14-xmin) / max(xmax-xmin, 1e-9) * 800
        y = 405 - (row.V17-ymin) / max(ymax-ymin, 1e-9) * 300
        content += f'<circle cx="{x:.2f}" cy="{y:.2f}" r="2.5" fill="{COLORS[int(row.Class)]}" opacity="0.5"/>'
    for i in range(5):
        content += f'<text x="{100+i*200}" y="435" text-anchor="middle" class="tick">{xmin+(xmax-xmin)*i/4:.1f}</text>'
        content += f'<text x="80" y="{409-i*75}" text-anchor="end" class="tick">{ymin+(ymax-ymin)*i/4:.1f}</text>'
    content += '<text x="485" y="475">V14</text><text transform="translate(22,280) rotate(-90)">V17</text>'
    return frame("V14 versus V17 by observed class", run_id + " | Up to 700 records/class; blue: legitimate, orange: fraud", content)


def render_all(df, importance, amount_bands, correlations, run_id):
    counts = df.Class.value_counts()
    return {
        "class_counts.svg": bars("Observed transaction classes", ["Legitimate", "Fraud"], [int(counts.get(0,0)), int(counts.get(1,0))], run_id, "Number of transactions"),
        "amount_distribution.svg": amount_histogram(df, run_id),
        "feature_scatter.svg": scatter(df, run_id),
        "amount_bands.svg": bars("Observed fraud rate by amount band", [b["band"] for b in amount_bands], [b["fraud_rate_pct"] or 0 for b in amount_bands], run_id + " | Rate = labeled fraud / transactions in each band; empty bands = 0 shown", "Fraud rate (%)"),
        "correlations.svg": bars("Absolute Pearson correlation with Class", list(correlations), [abs(v) for v in correlations.values()], run_id + " | Signed coefficients are in the metrics table", "Absolute correlation"),
        "feature_importance.svg": bars("Random Forest exploratory feature importance", list(importance), list(importance.values()), run_id + " | Sampled data; impurity importance is not predictive accuracy", "Impurity importance"),
    }
