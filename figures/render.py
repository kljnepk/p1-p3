"""Regenerate the two figures from the published observations. Requires Matplotlib."""
import json
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "evidence" / "recovery"
INK = "#193447"
TEAL = "#086B66"
AMBER = "#774A15"


def page(width, height):
    fig = plt.figure(figsize=(width,height), facecolor="white")
    ax = fig.add_axes([0,0,1,1],xlim=(0,width),ylim=(0,height))
    ax.axis("off")
    return fig, ax


def text(ax,x,y,value,size=11,color=INK,weight="normal",align="left"):
    ax.text(x,y,value,fontsize=size,color=color,fontweight=weight,ha=align,va="center",fontfamily="DejaVu Sans")


def export(fig, name):
    fig.savefig(ROOT/"figures"/name, dpi=150, metadata={"Software":"P1 + P3"})
    plt.close(fig)


def show_transfers():
    rows = json.loads((DATA/"two.json").read_text())["rows"]
    record = next(row for row in rows if row["arm"] == "p1")
    names = ("LEFT","RIGHT")
    steps = (("After restart", {t:"OUTBOX" for t in names}),
             ("Cooling returns", record["stages_with_chilling_only"]),
             ("Scanning returns", record["final_stages"]))
    fig, ax = page(8.4,3.05)
    text(ax,.32,2.76,"Two pending transfers",15,weight="bold")
    for i,t in enumerate(names):
        text(ax,.34,1.57-i*.64,t,10,weight="bold")
    for col,(label,states) in enumerate(steps):
        x=1.2+col*2.32
        text(ax,x+1.055,2.15,label,10.5,weight="bold",align="center")
        for i,t in enumerate(names):
            y=1.57-i*.64
            done = states[t] == "DONE"
            ax.add_patch(Rectangle((x,y-.245),2.11,.49, facecolor="#D9EEEA" if done else "#F5EADA", edgecolor="none"))
            text(ax,x+1.055,y,"Settled" if done else "Waiting",11.2,TEAL if done else AMBER,"bold","center")
    text(ax,.34,.28,f"Receiver ledger     {record['total_delivery_events']} deliveries   ·   {len(record['final_cargo'])} distinct loads   ·   {len(record['original_receipts'])} original receipts",10.4)
    export(fig,"two-transfers.png")


def show_calls():
    rows = json.loads((DATA/"summary.json").read_text())["main"]
    fig, ax = page(9,3.95)
    text(ax,.30,3.64,"Decision-service calls across 14 scenarios",15,weight="bold")
    phases=(("initial","Initial","#668399"),("incident_and_diagnosis","Incident and diagnosis",TEAL),
            ("followup","Follow-up","#B87B33"))
    for (key,label,color),x in zip(phases,(.33,1.67,4.8)):
        ax.add_patch(Rectangle((x,3.075),.17,.17,facecolor=color))
        text(ax,x+.24,3.16,label,10)
    methods=(("p1","P1"),("binary","Binary search"),("enumerate","Eight-state table"),("live","Direct reads"))
    left, scale=2.27,5.86/500
    for i,(key,label) in enumerate(methods):
        y=2.64-i*.59
        text(ax,.33,y,label,11.1,weight="bold" if i==0 else "normal")
        x=left
        counts=rows[key]["origin_by_phase"]
        for k,_,color in phases:
            width=counts[k]*scale
            ax.add_patch(Rectangle((x,y-.145),width,.29,facecolor=color,edgecolor="white",linewidth=.6))
            x+=width
        text(ax,x+.10,y,str(counts["total"]),11,weight="bold")
    ax.plot([left,left+500*scale],[.49,.49],color="#CCD6DD",linewidth=1)
    for q in range(0,501,100):
        x=left+q*scale
        ax.plot([x,x],[.45,.52],color="#80929C",linewidth=.8)
        text(ax,x,.26,str(q),8.6,color="#425C69",align="center")
    export(fig,"policy-calls.png")


if __name__ == "__main__":
    show_transfers()
    show_calls()
