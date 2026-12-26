"""python compare.py sql.csv powerbi.csv   (UTF-8, decimal point, unformatted values)"""
import csv,sys
from decimal import Decimal as D
def load(p):
    with open(p,encoding="utf-8-sig") as f:
        sep="\t" if "\t" in f.readline() else ","
        f.seek(0)
        rows=csv.reader(f,delimiter=sep)
        next(rows)
        out={}
        for row in rows:
            if not row:continue
            k,v=row
            if k in out:raise ValueError("Duplicate metric "+k)
            out[k]=D(v) if v else None
        return out
s,p=map(load,sys.argv[1:])
if len(p)!=45:raise ValueError("Expected 45 DAX values including test batch count")
w=csv.writer(sys.stdout)
w.writerow(["metric","SQL","Power BI","difference","status"])
for k,b in p.items():
    a=s.get(k)
    if a is None or b is None:w.writerow([k,a,b,"","REVIEW"]);continue
    tol=D("0.0000001") if k.endswith(("Share","Rate","Hours","Success","Customer")) and k not in ("Over 72 Hours",) else D("0.005") if k in ("Principal","91+ Principal","Mean Open Balance","Scheduled INR","Paid INR","Overdue EMIs","Recovered INR","Card Purchases","Disbursed INR","Modelled Provision","Snapshot Arrears","Successful Bank Value") else D(0)
    w.writerow([k,a,b,b-a,"PASS" if abs(a-b)<=tol else "CHECK"])
