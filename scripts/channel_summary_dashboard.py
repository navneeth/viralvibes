"""Static, self-contained review dashboard for channel summary audit results."""

from __future__ import annotations

import json
import os
import shutil
import tempfile
from pathlib import Path


TEMPLATE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Channel summary audit</title><style>
:root{color-scheme:light;--bg:#f4f6f5;--fg:#1a2420;--muted:#58665f;--panel:#fff;--line:#d8e0db;--accent:#176b56;--warn:#7b4e00;--warn-bg:#fff0c7;--good:#176b56}
*{box-sizing:border-box}body{margin:0;padding:20px;background:var(--bg);color:var(--fg);font:15px/1.5 system-ui,sans-serif}
main{max-width:1500px;margin:auto}h1{font-size:23px;margin:0 0 4px}h2{font-size:18px;margin:0}.lede{color:var(--muted);margin:0 0 16px}
.stats,.controls,.head,.badges{display:flex;flex-wrap:wrap;gap:8px;align-items:center}.stats{margin:14px 0}.stat{background:var(--panel);border:1px solid var(--line);padding:8px 12px;border-radius:6px;min-width:130px}.stat b{display:block;font-size:18px}.stat span,.muted{color:var(--muted);font-size:12px}
.controls{margin:12px 0 16px}.controls label{display:flex;align-items:center;gap:6px}.controls select,.controls input{font:inherit}.controls select{padding:5px 8px;border:1px solid var(--line);border-radius:4px;background:white}
.channel{background:var(--panel);border:1px solid var(--line);border-radius:6px;margin:0 0 14px;padding:14px}.head{justify-content:space-between;margin-bottom:12px}.head a,.evidence a{color:var(--accent)}
.badge{font-size:12px;border:1px solid var(--line);border-radius:20px;padding:2px 8px;color:var(--muted)}.columns{display:grid;grid-template-columns:repeat(var(--n),minmax(230px,1fr));gap:12px;overflow-x:auto}.col{min-width:0;border-top:2px solid var(--line);padding-top:7px}.col h3{margin:0 0 7px;font-size:13px;text-transform:uppercase;color:var(--muted);font-weight:650}.claim{margin:7px 0;padding:8px;border-left:3px solid var(--good);background:#f7faf8}.claim.flag{border-left-color:#c17a00;background:var(--warn-bg)}.claim p{margin:0 0 5px}.citations{font-size:12px;color:var(--muted)}.chips{margin-top:8px}.chip{display:inline-block;margin:2px;padding:2px 7px;background:#e8f1ed;border-radius:10px;font-size:12px}.wiki{white-space:pre-wrap;overflow-wrap:anywhere;max-height:380px;overflow:auto}.review{color:var(--warn)}.more button{padding:7px 12px;border:1px solid var(--line);border-radius:4px;background:#fff;cursor:pointer}.skipped{margin:18px 0;border-top:1px solid var(--line);padding-top:12px}.skipped li{margin:4px 0}
@media(max-width:720px){body{padding:12px}.columns{grid-template-columns:1fr;overflow:visible}.head{align-items:flex-start}.channel{padding:10px}}
</style></head><body><main>
<h1>Channel summary audit</h1><p class="lede">Creator summaries may use pretrained model knowledge. They are unverified drafts until reviewed; model similarity is not an accuracy measure.</p>
<div id="stats" class="stats"></div><div class="controls"><span id="models"></span>
<label>Sort <select id="sort"><option value="flag">Most flagged claims</option><option value="agreement">Lowest model agreement</option><option value="name">Channel name</option></select></label>
<label><input id="onlyflag" type="checkbox"> Only flagged channels</label></div><div id="cards"></div><div id="more" class="more"></div>
<section class="skipped"><h2>Not summarized</h2><ul id="skipped"></ul></section></main>
<script>const D=__DATA__,M=D.models,on=new Set(M),PAGE=20;let shown=PAGE;const $=id=>document.getElementById(id);
const el=(tag,cls,text)=>{const node=document.createElement(tag);if(cls)node.className=cls;if(text!=null)node.textContent=text;return node};
const usable=(row,key)=>row.models[key]||null;
const active=()=>M.filter(key=>on.has(key));
function renderStats(){const add=(value,label)=>{const box=el('div','stat');box.append(el('b','',value),el('span','',label));$('stats').append(box)};
add(D.rows.length+' channels','with channel evidence');M.forEach(key=>{const results=D.rows.map(row=>usable(row,key)).filter(Boolean);const flags=results.reduce((n,r)=>n+r.sentence_scores.filter(s=>s.flagged).length,0);add(results.length+' / '+D.rows.length,key+' results · '+flags+' flagged claims')});
const agreements=D.rows.map(row=>row.cross&&row.cross.summary_similarity).filter(value=>value!=null);if(agreements.length)add((agreements.reduce((a,b)=>a+b,0)/agreements.length).toFixed(2),'mean model summary similarity · review only')}
function addChips(parent,items,label){for(const item of items||[]){const value=item[label];if(value)parent.append(el('span','chip',value))}}
function renderRow(row){const card=el('article','channel'),head=el('div','head'),title=el('div',''),name=el('h2','',row.title),subtitle=el('div','muted',row.handle+' · '+row.creator_id);
title.append(name,subtitle);if(row.channel_url){const link=el('a','', 'YouTube channel');link.href=row.channel_url;link.target='_blank';link.rel='noopener noreferrer';head.append(title,link)}else head.append(title);card.append(head);
if(row.cross){const note=el('div','badges');note.append(el('span','badge','model similarity '+row.cross.summary_similarity+' · review only'));card.append(note)}
const cols=el('div','columns');cols.style.setProperty('--n',String(active().length+1));
for(const key of active()){const col=el('section','col');col.append(el('h3','',key));const result=usable(row,key);if(!result){col.append(el('p','muted','not run'));cols.append(col);continue}
col.append(el('p','muted',result.model||key));const verification=result.verification_status==='unverified_model_knowledge'?'Unverified · model knowledge':(result.verification_status||'Verification unavailable');col.append(el('span','badge review',(result.publication_status||'status unavailable')+' · '+verification));if(result.review_required||result.status!=='ok')col.append(el('span','badge review','Review required · '+(result.status||'unknown')));if(result.summary){const profile=el('p','profile',result.summary);profile.style.overflowWrap='anywhere';col.append(profile)}for(const item of result.sentence_scores||[]){const claim=el('div','claim'+(item.flagged?' flag':'')),p=el('p','',item.sentence),cite=el('div','citations','similarity '+(item.support==null?'n/a':item.support)+' · evidence '+(item.evidence_ids||[]).join(', '));if(item.sentence!==result.summary)claim.append(p);claim.append(cite);col.append(claim)}
addChips(col,result.topics,'topic');addChips(col,result.formats,'format');cols.append(col)}
const wiki=el('section','col');wiki.append(el('h3','','Wikipedia context'));if(row.wiki&&row.wiki.status==='ok'){const link=el('a','',row.wiki.title);link.href=row.wiki.url;link.target='_blank';link.rel='noopener noreferrer';wiki.append(link);if(!row.wiki.title_overlap)wiki.append(el('p','review','Channel title does not overlap the page title; verify this match.'));wiki.append(el('p','wiki',row.wiki.text||'No lead extract.'))}else wiki.append(el('p','muted',row.wiki&&row.wiki.status==='error'?'Lookup failed: '+row.wiki.error:'No suitable Wikipedia page found.'));cols.append(wiki);card.append(cols);
const evidence=el('details','evidence'),summary=el('summary','','Source evidence ('+row.evidence.length+')'),list=el('ul','');evidence.append(summary,list);for(const item of row.evidence){const li=el('li',''),text=el('span','',item.evidence_id+' · '+item.text+' ');li.append(text);if(item.url){const link=el('a','','open');link.href=item.url;link.target='_blank';link.rel='noopener noreferrer';li.append(link)}list.append(li)}card.append(evidence);return card}
function render(){const sort=$('sort').value,onlyflag=$('onlyflag').checked,rows=D.rows.filter(row=>!onlyflag||active().some(key=>{const result=usable(row,key);return result&&(result.review_required||result.status!=='ok'||(result.sentence_scores||[]).some(item=>item.flagged))}));
rows.sort((a,b)=>{if(sort==='name')return a.title.localeCompare(b.title);if(sort==='agreement')return (a.cross?.summary_similarity??2)-(b.cross?.summary_similarity??2);const flags=row=>active().reduce((n,key)=>{const result=usable(row,key);return n+(result?((result.review_required||result.status!=='ok')?1:0)+(result.sentence_scores||[]).filter(item=>item.flagged).length:0)},0);return flags(b)-flags(a)});
$('cards').replaceChildren(...rows.slice(0,shown).map(renderRow));$('more').replaceChildren();if(rows.length>shown){const button=el('button','','Show more ('+(rows.length-shown)+' left)');button.onclick=()=>{shown+=PAGE;render()};$('more').append(button)}}
M.forEach(key=>{const label=el('label',''),input=document.createElement('input');input.type='checkbox';input.checked=true;input.onchange=()=>{input.checked?on.add(key):on.delete(key);shown=PAGE;render()};label.append(input,document.createTextNode(' '+key+' '));$('models').append(label)});
$('sort').onchange=()=>{shown=PAGE;render()};$('onlyflag').onchange=()=>{shown=PAGE;render()};renderStats();render();
const skipped=$('skipped');if(D.skipped.length){for(const item of D.skipped){skipped.append(el('li','',item.handle+' · '+item.status+(item.error?': '+item.error:'')))}}else skipped.append(el('li','muted','None'));</script></body></html>"""


def dashboard(
    rows: list[dict], skipped: list[dict], models: list[str], out: Path, shard: int = 200
):
    """Write self-contained, sharded HTML files and return their paths."""
    if shard < 1:
        raise ValueError("shard must be positive")
    out = Path(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    parts = [rows[index : index + shard] for index in range(0, len(rows), shard)] or [[]]
    stage = Path(tempfile.mkdtemp(prefix=f".{out.name}.stage-", dir=out.parent))
    backup = out.with_name(f".{out.name}.backup-{os.getpid()}")
    try:
        names = []
        for index, part in enumerate(parts, 1):
            data = json.dumps(
                {"models": list(models), "rows": part, "skipped": skipped if index == 1 else []},
                ensure_ascii=False,
            )
            data = (
                data.replace("&", "\\u0026")
                .replace("<", "\\u003c")
                .replace(">", "\\u003e")
                .replace("\u2028", "\\u2028")
                .replace("\u2029", "\\u2029")
            )
            name = "dashboard.html" if index == 1 else f"dashboard-{index}.html"
            (stage / name).write_text(TEMPLATE.replace("__DATA__", data), encoding="utf-8")
            names.append(name)

        if backup.exists():
            shutil.rmtree(backup)
        if out.exists():
            os.replace(out, backup)
        try:
            os.replace(stage, out)
        except Exception:
            if backup.exists() and not out.exists():
                os.replace(backup, out)
            raise
        if backup.exists():
            shutil.rmtree(backup)
        return [out / name for name in names]
    finally:
        if stage.exists():
            shutil.rmtree(stage)


def review_metrics_figure(rows: list[dict], models: list[str]):
    """Return a compact chart of flagged claims per model for notebook review."""
    import matplotlib.pyplot as plt

    flagged_counts = []
    for model_key in models:
        flagged_counts.append(
            sum(
                sum(1 for score in result.get("sentence_scores", []) if score.get("flagged"))
                for row in rows
                if (result := row.get("models", {}).get(model_key)) is not None
            )
        )
    fig, axis = plt.subplots(figsize=(max(6, len(models) * 1.5), 3.5))
    axis.bar(models, flagged_counts, color="#176b56")
    axis.set_title("Claims flagged for human review")
    axis.set_ylabel("Flagged claims")
    axis.tick_params(axis="x", labelrotation=15)
    axis.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    return fig
