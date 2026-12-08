"""
Consumer Complaints About Financial Products — Streamlit dashboard (CFPB data).

Data: dbt marts in Snowflake (CFPB_DB.ANALYTICS), refreshed daily by the Airflow pipeline.
Run:  streamlit run app.py
"""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from data import complete_cutoff, load_data

st.set_page_config(page_title="Financial Product Complaints", page_icon="📊", layout="wide")

# ======================================================================================
# Visual system (validated reference palette from the dataviz guidelines)
# ======================================================================================
# Categorical slots in fixed order; a product group keeps its color whatever the filters are.
PRODUCT_GROUPS = [
    "Credit Reporting", "Debt Collection & Management", "Cards", "Banking",
    "Consumer Loans", "Payments & Crypto", "Mortgage", "Other",
]
GROUP_COLORS = dict(zip(PRODUCT_GROUPS, [
    "#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647",
]))
SEQUENTIAL_BLUES = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
NEUTRAL_BAR = "#5b6b7f"        # single-series bars: no categorical meaning
TEXT_PRIMARY = "#191919"
TEXT_SECONDARY = "#666666"
GRID = "#ececec"
INCOMPLETE_FILL = "rgba(102,102,102,0.10)"
PLOTLY_CONFIG = {"displayModeBar": False}


def style(fig: go.Figure, height: int = 380, legend: bool = True) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(l=10, r=10, t=30, b=10),
        paper_bgcolor="white",
        plot_bgcolor="white",
        font=dict(family="Inter, -apple-system, Segoe UI, sans-serif", size=13, color=TEXT_PRIMARY),
        hoverlabel=dict(bgcolor="white", font_size=13, font_color=TEXT_PRIMARY),
        showlegend=legend,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0, title_text="",
                    font=dict(color=TEXT_SECONDARY)),
    )
    fig.update_xaxes(showgrid=False, linecolor=GRID, tickfont=dict(color=TEXT_SECONDARY), title_text="")
    fig.update_yaxes(gridcolor=GRID, zeroline=False, tickfont=dict(color=TEXT_SECONDARY), title_text="")
    return fig


def fmt(n: float) -> str:
    """Compact number: 7.0M, 412K, 950."""
    n = float(n)
    if abs(n) >= 1e6:
        return f"{n / 1e6:.1f}M"
    if abs(n) >= 1e4:
        return f"{n / 1e3:.0f}K"
    if abs(n) >= 1e3:
        return f"{n / 1e3:.1f}K"
    return f"{n:,.0f}"


def pct(x: float | None, signed: bool = False) -> str:
    if x is None or pd.isna(x):
        return "n/a"
    return f"{x:+.1%}" if signed else f"{x:.1%}"


# ======================================================================================
# Data
# ======================================================================================
try:
    data = load_data()
except Exception as exc:  # show a readable message instead of a stack trace
    st.error(f"Could not load data from Snowflake. Check .streamlit/secrets.toml.\n\n{exc}")
    st.stop()

CUTOFF = complete_cutoff()                      # data before this date is fully published
CUTOFF_MONTH = CUTOFF.to_period("M").to_timestamp()
refresh = data["refresh"].iloc[0]
all_months = sorted(data["company"]["month_start"].unique())

# ======================================================================================
# Sidebar filters
# ======================================================================================
st.sidebar.header("Filters")

month_range = st.sidebar.select_slider(
    "Months",
    options=all_months,
    value=(all_months[0], all_months[-1]),
    format_func=lambda m: pd.Timestamp(m).strftime("%b %Y"),
)

exclude_cr = st.sidebar.toggle(
    "Exclude credit reporting",
    value=True,
    help="Credit reporting complaints make up most of the data and dwarf every other product. "
         "Exclude them to compare the remaining products and companies.",
)

group_options = [g for g in PRODUCT_GROUPS if not (exclude_cr and g == "Credit Reporting")]
selected_groups = st.sidebar.multiselect("Product groups", group_options, default=group_options)

st.sidebar.divider()
st.sidebar.caption(
    f"**Data through:** {pd.Timestamp(refresh['data_through']):%b %d, %Y}  \n"
    f"**Last refreshed:** {pd.Timestamp(refresh['last_loaded_at']):%b %d, %Y %H:%M} UTC  \n"
    "Refreshed daily by Airflow (CFPB API → Snowflake → dbt)."
)

if not selected_groups:
    st.warning("Select at least one product group.")
    st.stop()


def apply_filters(df: pd.DataFrame) -> pd.DataFrame:
    mask = (
        df["month_start"].between(pd.Timestamp(month_range[0]), pd.Timestamp(month_range[1]))
        & df["product_group"].isin(selected_groups)
    )
    if exclude_cr:
        mask &= ~df["is_credit_reporting"]
    return df[mask]


company = apply_filters(data["company"])
issue = apply_filters(data["issue"])
state = apply_filters(data["state"])
daily = apply_filters(data["daily"])

if company.empty:
    st.warning("No complaints match the current filters.")
    st.stop()

# "Complete" months (fully published) inside the selected range, used for growth comparisons.
selected_months = sorted(company["month_start"].unique())
complete_months = [m for m in selected_months if (pd.Timestamp(m) + pd.offsets.MonthEnd(0)) < CUTOFF]
can_compare = len(complete_months) >= 6
recent_3, prior_3 = (complete_months[-3:], complete_months[-6:-3]) if can_compare else ([], [])


def period_label(months: list) -> str:
    return f"{pd.Timestamp(months[0]):%b}–{pd.Timestamp(months[-1]):%b %Y}"


def growth_by(df: pd.DataFrame, keys: list[str], min_prior: int = 0) -> pd.DataFrame:
    """Complaints in the last 3 complete months vs. the 3 before, per key."""
    if not can_compare:
        return pd.DataFrame(columns=keys + ["recent", "prior", "change", "growth"])
    recent = df[df["month_start"].isin(recent_3)].groupby(keys)["complaints"].sum().rename("recent")
    prior = df[df["month_start"].isin(prior_3)].groupby(keys)["complaints"].sum().rename("prior")
    out = pd.concat([recent, prior], axis=1).fillna(0).reset_index()
    out["change"] = out["recent"] - out["prior"]
    out["growth"] = out["change"] / out["prior"].where(out["prior"] > 0)
    return out[out["prior"] >= min_prior]


def shade_incomplete(fig: go.Figure, x_max) -> None:
    """Grey band over the months CFPB is still publishing."""
    if pd.Timestamp(x_max) >= CUTOFF_MONTH:
        fig.add_vrect(
            x0=CUTOFF_MONTH - pd.Timedelta(days=15), x1=pd.Timestamp(x_max) + pd.Timedelta(days=15),
            fillcolor=INCOMPLETE_FILL, line_width=0, layer="below",
            annotation_text="incomplete (publishing delay)", annotation_position="top left",
            annotation_font=dict(size=11, color=TEXT_SECONDARY),
        )


# ======================================================================================
# Header
# ======================================================================================
st.title("Consumer Complaints About Financial Products")
scope = "excluding credit reporting" if exclude_cr else "all products"
st.caption(
    f"{fmt(company['complaints'].sum())} complaints · "
    f"{pd.Timestamp(month_range[0]):%b %Y} – {pd.Timestamp(month_range[1]):%b %Y} · {scope} · "
    "Source: CFPB Consumer Complaint Database"
)
if exclude_cr:
    st.info(
        "Credit reporting complaints make up most of the data and are **excluded by default** so other "
        "products are easier to compare. Turn off the toggle in the sidebar to include them.",
        icon="ℹ️",
    )

tab_overview, tab_companies, tab_issues, tab_geo = st.tabs(
    ["📈 Overview & Trends", "🏦 Companies", "🧩 Issues", "🗺️ Geography"]
)

# ======================================================================================
# Tab 1 — Overview & Trends
# ======================================================================================
with tab_overview:
    total = company["complaints"].sum()
    n_companies = company.loc[company["complaints"] > 0, "company_name"].nunique()
    if can_compare:
        recent_total = company.loc[company["month_start"].isin(recent_3), "complaints"].sum()
        prior_total = company.loc[company["month_start"].isin(prior_3), "complaints"].sum()
        overall_growth = (recent_total - prior_total) / prior_total if prior_total else None
    else:
        overall_growth = None

    c1, c2, c3 = st.columns(3)
    c1.metric("Total complaints", fmt(total), border=True)
    c2.metric("Companies with complaints", f"{n_companies:,}", border=True)
    c3.metric(
        "3-month growth", pct(overall_growth, signed=True), border=True,
        help=(f"{period_label(recent_3)} vs {period_label(prior_3)} (complete months only)"
              if can_compare else "Select at least 6 complete months to compare."),
    )

    # --- Monthly trend by product group --------------------------------------------
    st.subheader("Monthly complaint volume by product group")
    st.caption(
        "⏳ CFPB publishes a complaint only after the company responds or 15 days pass, so the most recent "
        "~30 days (grey band) are still incomplete. The pipeline re-pulls them daily, so these numbers will rise."
    )
    monthly = company.groupby(["month_start", "product_group"], as_index=False)["complaints"].sum()
    groups_present = [g for g in PRODUCT_GROUPS if g in monthly["product_group"].unique()]
    fig = px.line(
        monthly, x="month_start", y="complaints", color="product_group", markers=True,
        color_discrete_map=GROUP_COLORS, category_orders={"product_group": groups_present},
        labels={"month_start": "Month", "complaints": "Complaints", "product_group": "Product group"},
    )
    fig.update_traces(line=dict(width=2.5), marker=dict(size=7, line=dict(width=1.5, color="white")),
                      hovertemplate="%{y:,.0f}")
    fig.update_layout(hovermode="x unified")
    fig.update_xaxes(dtick="M1", tickformat="%b %Y")
    shade_incomplete(fig, monthly["month_start"].max())
    st.plotly_chart(style(fig, 400), width="stretch", config=PLOTLY_CONFIG)

    # --- Day-of-week x month heatmap -------------------------------------------------
    st.subheader("Average complaints per day — weekday × month")
    complete_days = daily[daily["date_day"] < CUTOFF]
    if not complete_days.empty:
        per_day = complete_days.groupby(["date_day", "month_start", "day_of_week_iso", "day_name"],
                                        as_index=False)["complaints"].sum()
        heat = per_day.groupby(["day_of_week_iso", "day_name", "month_start"], as_index=False)["complaints"].mean()
        heat["month"] = heat["month_start"].dt.strftime("%b %Y")
        pivot = heat.pivot_table(index=["day_of_week_iso", "day_name"], columns="month_start",
                                 values="complaints").sort_index()
        fig = go.Figure(go.Heatmap(
            z=pivot.values,
            x=[pd.Timestamp(m).strftime("%b %Y") for m in pivot.columns],
            y=[d for _, d in pivot.index],
            colorscale=[[i / (len(SEQUENTIAL_BLUES) - 1), c] for i, c in enumerate(SEQUENTIAL_BLUES)],
            xgap=2, ygap=2,
            hovertemplate="%{y}, %{x}<br>%{z:,.0f} complaints/day<extra></extra>",
            colorbar=dict(title="per day", thickness=12),
        ))
        fig.update_yaxes(autorange="reversed", gridcolor="rgba(0,0,0,0)")
        st.plotly_chart(style(fig, 300, legend=False), width="stretch", config=PLOTLY_CONFIG)

# ======================================================================================
# Tab 2 — Companies
# ======================================================================================
with tab_companies:
    by_company = company.groupby("company_name", as_index=False)[
        ["complaints", "complete_complaints", "complete_timely_complaints"]].sum()
    by_company["timely_rate"] = (by_company["complete_timely_complaints"]
                                 / by_company["complete_complaints"].where(by_company["complete_complaints"] > 0))
    by_company["untimely"] = by_company["complete_complaints"] - by_company["complete_timely_complaints"]
    by_company["share"] = by_company["complaints"] / by_company["complaints"].sum()
    main_group = (company.groupby(["company_name", "product_group"])["complaints"].sum()
                  .reset_index().sort_values("complaints", ascending=False)
                  .drop_duplicates("company_name").set_index("company_name")["product_group"])
    by_company["main_product_group"] = by_company["company_name"].map(main_group)
    comp_growth = growth_by(company, ["company_name"])[["company_name", "growth", "prior"]]
    by_company = by_company.merge(comp_growth, on="company_name", how="left")
    by_company.loc[by_company["prior"].fillna(0) < 100, "growth"] = None    # avoid noisy % on tiny bases
    by_company = by_company.sort_values("complaints", ascending=False).reset_index(drop=True)

    st.subheader("Companies by complaint volume")
    table = by_company.head(100)[["company_name", "complaints", "share", "growth", "timely_rate",
                                  "main_product_group"]].copy()
    table.insert(0, "rank", range(1, len(table) + 1))
    st.dataframe(
        table, hide_index=True, width="stretch", height=560,
        column_config={
            "rank": st.column_config.NumberColumn("#", width="small"),
            "company_name": st.column_config.TextColumn("Company", width="large"),
            "complaints": st.column_config.NumberColumn("Complaints", format="localized"),
            "share": st.column_config.ProgressColumn("Share of complaints", format="percent", min_value=0,
                                                     max_value=float(by_company["share"].max()), width="medium"),
            "growth": st.column_config.NumberColumn(
                "3-mo growth", format="percent",
                help=(f"{period_label(recent_3)} vs {period_label(prior_3)}; blank when the prior "
                      "period has fewer than 100 complaints" if can_compare else "Needs 6 complete months")),
            "timely_rate": st.column_config.NumberColumn(
                "Timely", format="percent", help="Share of complaints older than 30 days answered on time"),
            "main_product_group": st.column_config.TextColumn("Main product"),
        },
    )
    st.caption("Top 100 companies in the current selection. Click a column header to sort.")

    # --- Least timely companies ----------------------------------------------------
    st.subheader("Least timely companies")
    MIN_COMPLETE = 500
    eligible = by_company[by_company["complete_complaints"] >= MIN_COMPLETE]
    laggards = eligible[eligible["timely_rate"] < 0.99].sort_values("timely_rate").head(10)
    if laggards.empty:
        st.write(f"Every company with {MIN_COMPLETE}+ complete complaints answers at least 99% on time.")
    else:
        lag = laggards.iloc[::-1]
        fig = go.Figure(go.Bar(
            x=lag["timely_rate"], y=lag["company_name"], orientation="h",
            marker=dict(color=NEUTRAL_BAR, cornerradius=4),
            text=[f"{pct(r)} · {int(u):,} late" for r, u in zip(lag["timely_rate"], lag["untimely"])],
            textposition="outside", textfont=dict(color=TEXT_SECONDARY, size=12),
            customdata=lag[["complete_complaints", "untimely", "main_product_group"]],
            hovertemplate="<b>%{y}</b><br>%{x:.1%} answered on time<br>%{customdata[1]:,} of "
                          "%{customdata[0]:,} complaints not answered on time<br>Main product: %{customdata[2]}"
                          "<extra></extra>",
        ))
        fig.update_xaxes(range=[0, 1.25], tickformat=".0%", tickvals=[0, 0.25, 0.5, 0.75, 1], gridcolor=GRID)
        fig.update_yaxes(gridcolor="rgba(0,0,0,0)")
        st.plotly_chart(style(fig, 380, legend=False), width="stretch", config=PLOTLY_CONFIG)
        st.caption(f"Companies with {MIN_COMPLETE}+ complaints older than 30 days and a timely rate below 99%.")

    # --- Company drill-down ------------------------------------------------------------
    st.subheader("Company drill-down")
    chosen = st.selectbox("Company", by_company["company_name"].head(300), index=0)
    one = company[company["company_name"] == chosen]
    trend = one.groupby("month_start", as_index=False)["complaints"].sum()
    fig = go.Figure(go.Scatter(
        x=trend["month_start"], y=trend["complaints"], mode="lines+markers",
        line=dict(color=NEUTRAL_BAR, width=2.5), marker=dict(size=8, color=NEUTRAL_BAR),
        hovertemplate="%{x|%b %Y}: %{y:,} complaints<extra></extra>",
    ))
    fig.update_xaxes(dtick="M1", tickformat="%b %Y")
    shade_incomplete(fig, trend["month_start"].max())
    fig.update_layout(title=dict(text=f"Monthly complaints — {chosen}", font=dict(size=14)))
    st.plotly_chart(style(fig, 340, legend=False), width="stretch", config=PLOTLY_CONFIG)

    mix = one.groupby(["product_group", "product"], as_index=False)["complaints"].sum()
    mix = mix[mix["complaints"] > 0].sort_values("complaints", ascending=True).tail(8)
    fig = go.Figure(go.Bar(
        x=mix["complaints"], y=mix["product"], orientation="h",
        marker=dict(color=[GROUP_COLORS[g] for g in mix["product_group"]], cornerradius=4),
        text=[f"{int(v):,}" for v in mix["complaints"]], textposition="outside",
        textfont=dict(color=TEXT_SECONDARY, size=12), cliponaxis=False,
        customdata=mix["product_group"],
        hovertemplate="<b>%{y}</b><br>%{x:,} complaints<br>%{customdata}<extra></extra>",
    ))
    fig.update_layout(title=dict(text=f"Complaints by product — {chosen}", font=dict(size=14)))
    fig.update_xaxes(gridcolor=GRID)
    fig.update_yaxes(gridcolor="rgba(0,0,0,0)")
    st.plotly_chart(style(fig, max(220, 60 + 40 * len(mix)), legend=False), width="stretch",
                    config=PLOTLY_CONFIG)

# ======================================================================================
# Tab 3 — Issues
# ======================================================================================
with tab_issues:
    st.subheader("Top issues")
    tree = issue.groupby(["product_group", "product", "issue"], as_index=False)["complaints"].sum()
    tree = tree[tree["complaints"] > 0]
    products_by_volume = (tree.groupby("product")["complaints"].sum()
                          .sort_values(ascending=False).index.tolist())
    pick_product = st.selectbox("Product", ["All products"] + products_by_volume, index=0)
    scope_df = tree if pick_product == "All products" else tree[tree["product"] == pick_product]
    scope_total = max(scope_df["complaints"].sum(), 1)
    top_issues = (scope_df.groupby(["issue", "product_group"], as_index=False)["complaints"].sum()
                  .sort_values("complaints", ascending=False).head(15))
    top_issues["share"] = top_issues["complaints"] / scope_total
    if pick_product == "All products":
        # The same issue name can appear under several products; list them for the hover.
        prod_list = scope_df.groupby("issue")["product"].apply(lambda s: ", ".join(sorted(set(s))))
        top_issues["products"] = top_issues["issue"].map(prod_list)
    else:
        top_issues["products"] = pick_product
    top_issues = top_issues.iloc[::-1]
    # Zero-width suffixes keep y labels unique if one issue spans two product groups.
    labels = [i + "​" * n for n, i in enumerate(top_issues["issue"])]
    fig = go.Figure(go.Bar(
        x=top_issues["complaints"], y=labels, orientation="h",
        marker=dict(color=[GROUP_COLORS.get(g, "#d9d9d9") for g in top_issues["product_group"]],
                    cornerradius=4),
        text=[f"{fmt(c)} ({pct(s)})" for c, s in zip(top_issues["complaints"], top_issues["share"])],
        textposition="outside", textfont=dict(color=TEXT_SECONDARY, size=12), cliponaxis=False,
        customdata=top_issues[["issue", "products", "share"]],
        hovertemplate="<b>%{customdata[0]}</b><br>Product: %{customdata[1]}"
                      "<br>%{x:,} complaints (%{customdata[2]:.1%})<extra></extra>",
    ))
    fig.update_xaxes(showticklabels=False, gridcolor="rgba(0,0,0,0)",
                     range=[0, top_issues["complaints"].max() * 1.25])
    fig.update_yaxes(gridcolor="rgba(0,0,0,0)")
    fig = style(fig, max(260, 60 + 32 * len(top_issues)), legend=False)
    fig.update_layout(margin=dict(r=40))
    st.plotly_chart(fig, width="stretch", config=PLOTLY_CONFIG)
    st.caption("Top 15 issues by complaint count; % is the share of complaints for the selected product. "
               "Pick a product to see its issues.")

    st.subheader("Rising issues")
    if can_compare:
        rising = growth_by(issue, ["product", "product_group", "issue"], min_prior=50)
        rising = rising[rising["change"] > 0].sort_values("change", ascending=False).head(10).iloc[::-1]
        if rising.empty:
            st.write("No issue grew in the latest complete quarter for this selection.")
        else:
            max_len = 55

            def short_label(issue_name: str) -> str:
                return issue_name if len(issue_name) <= max_len else issue_name[: max_len - 1].rstrip() + "…"

            # Zero-width suffixes keep labels unique (the same issue can rise under two products).
            rising["label"] = [short_label(i) + "​" * n for n, i in enumerate(rising["issue"])]
            fig = go.Figure(go.Bar(
                x=rising["change"], y=rising["label"], orientation="h",
                marker=dict(color=[GROUP_COLORS[g] for g in rising["product_group"]], cornerradius=4),
                text=[f"+{fmt(c)} ({pct(g, True)})" for c, g in zip(rising["change"], rising["growth"])],
                textposition="outside", textfont=dict(color=TEXT_SECONDARY, size=12),
                customdata=rising[["issue", "product", "prior", "recent"]],
                hovertemplate="<b>%{customdata[0]}</b><br>Product: %{customdata[1]}"
                              "<br>%{customdata[2]:,.0f} → %{customdata[3]:,.0f} complaints<extra></extra>",
            ))
            fig.update_traces(cliponaxis=False)
            # Leave room right of the longest bar for its "+xx (+yy%)" label.
            fig.update_xaxes(showticklabels=False, gridcolor="rgba(0,0,0,0)",
                             range=[0, rising["change"].max() * 1.35])
            fig.update_yaxes(gridcolor="rgba(0,0,0,0)")
            fig = style(fig, 440, legend=False)
            fig.update_layout(margin=dict(r=40))
            st.plotly_chart(fig, width="stretch", config=PLOTLY_CONFIG)
            st.caption(f"Change in complaints over 3 months ({period_label(recent_3)} vs {period_label(prior_3)}).  \n"
                       "**Note:** Only fully published months are compared, and issues with fewer than 50 "
                       "complaints in the earlier period are left out.")
    else:
        st.write("Select at least 6 complete months to compare issue growth.")

# ======================================================================================
# Tab 4 — Geography
# ======================================================================================
with tab_geo:
    by_state = state.groupby(["state_code", "state_name"], as_index=False).agg(
        complaints=("complaints", "sum"), population=("population", "first"))
    by_state["per_100k"] = by_state["complaints"] / by_state["population"] * 100_000
    national_rate = by_state["complaints"].sum() / data["state"].drop_duplicates("state_code")["population"].sum() * 100_000

    st.subheader("Complaints by state")
    metric = st.radio("Show", ["Per 100k residents", "Total complaints"], horizontal=True)
    col = "per_100k" if metric == "Per 100k residents" else "complaints"
    fig = px.choropleth(
        by_state, locations="state_code", locationmode="USA-states", scope="usa", color=col,
        color_continuous_scale=SEQUENTIAL_BLUES,
        custom_data=["state_name", "complaints", "per_100k"],
    )
    fig.update_traces(
        marker_line_color="white", marker_line_width=1,
        hovertemplate="<b>%{customdata[0]}</b><br>%{customdata[1]:,} complaints"
                      "<br>%{customdata[2]:,.0f} per 100k residents<extra></extra>",
    )
    fig.update_layout(coloraxis_colorbar=dict(title="per 100k" if col == "per_100k" else "complaints",
                                              thickness=12),
                      geo=dict(bgcolor="white", lakecolor="white", showlakes=False))
    st.plotly_chart(style(fig, 480, legend=False), width="stretch", config=PLOTLY_CONFIG)

    ranked = by_state.sort_values("per_100k", ascending=False).reset_index(drop=True)
    st.caption("Population: US Census Bureau, July 1, 2025 estimates.")

    st.subheader("State drill-down")
    pick = st.selectbox("State", ranked["state_name"], index=0)
    srow = ranked[ranked["state_name"] == pick].iloc[0]
    rank = int(ranked.index[ranked["state_name"] == pick][0]) + 1
    m1, m2, m3 = st.columns(3)
    m1.metric("Complaints", fmt(srow["complaints"]), border=True)
    m2.metric("Per 100k residents", f"{srow['per_100k']:,.0f}", border=True)
    m3.metric("Rank (per 100k)", f"#{rank} of {len(ranked)}", border=True)

    st_mix = state[state["state_name"] == pick].groupby("product_group", as_index=False)["complaints"].sum()
    st_mix["share"] = st_mix["complaints"] / st_mix["complaints"].sum()
    st_mix["order"] = st_mix["product_group"].map({g: i for i, g in enumerate(PRODUCT_GROUPS)})
    st_mix = st_mix.sort_values("order", ascending=False)
    fig = go.Figure(go.Bar(
        x=st_mix["share"], y=st_mix["product_group"], orientation="h",
        marker=dict(color=[GROUP_COLORS[g] for g in st_mix["product_group"]], cornerradius=4),
        text=[pct(s) for s in st_mix["share"]], textposition="outside",
        textfont=dict(color=TEXT_SECONDARY, size=12),
        customdata=st_mix["complaints"],
        hovertemplate="<b>%{y}</b><br>%{x:.1%} of the state's complaints (%{customdata:,})<extra></extra>",
    ))
    fig.update_xaxes(tickformat=".0%", gridcolor=GRID)
    fig.update_yaxes(gridcolor="rgba(0,0,0,0)")
    fig.update_layout(title=dict(text=f"Product mix — {pick}", font=dict(size=14)))
    st.plotly_chart(style(fig, 340, legend=False), width="stretch", config=PLOTLY_CONFIG)
