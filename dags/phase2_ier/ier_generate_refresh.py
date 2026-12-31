"""Phase 2 deterministic synthetic batches. Does not write baseline CSVs or DB."""
import argparse, calendar, csv, hashlib, json, random, time, tempfile, shutil
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path
ROOT = Path(__file__).resolve().parent
NAMES = ['01_master_data.csv','02_manufacturing_data.csv','03_manufacturer_delivery_data.csv','04_warehouse_data.csv']
def read(p):
    with p.open(encoding='utf-8-sig', newline='') as f:
        r=csv.DictReader(f); return r.fieldnames,list(r)
def digest(p):
    h=hashlib.sha256()
    with p.open('rb') as f:
        for b in iter(lambda:f.read(1048576),b''): h.update(b)
    return h.hexdigest()
def day(x): return date.fromisoformat(x[:10])
def n(x,k): return int(x[k])
def setrow(r,**kw): return dict(r,**{k:str(v) for k,v in kw.items()})
def addmonths(d,m):
    y,mo=divmod(d.year*12+d.month-1+m,12);mo+=1
    return date(y,mo,min(d.day,calendar.monthrange(y,mo)[1]))
def dkey(r): return r['ShipmentID'],r['ShipmentLineNumber']
def wkey(r): return r['InboundShipmentID'],r['InboundShipmentLineNumber']
def checkdigit(s): return s+str((-sum(int(c)*(3 if i%2==0 else 1) for i,c in enumerate(reversed(s))))%10)
def generate(data,out,batch,preview=False):
    starttime=time.perf_counter(); rng=random.Random(202600+batch)
    first=date(2026,batch,1); last=date(2026,batch,calendar.monthrange(2026,batch)[1]); prefix=f'IER-R{batch}'
    dest=out/f'R{batch}'; prev=out/'R1'
    hashes={x:digest(data/x) for x in NAMES}
    if dest.exists():
        man=verify(dest,hashes); print(json.dumps(man,indent=2)); print('Already generated; no files changed.'); return man
    base=[read(data/x) for x in NAMES]; (mh,master),(ph,mfg),(dh,delivery),(wh,warehouse)=base
    if (len(master),len(mfg),len(delivery),len(warehouse))!=(63,561,999,112184): raise ValueError('Expected untouched baseline source counts')
    previous_hash=None
    if batch==2:
        pm=verify(prev,hashes);previous_hash=digest(prev/'manifest.json')
        mfg+=read(prev/NAMES[1])[1];delivery+=read(prev/NAMES[2])[1];warehouse+=read(prev/NAMES[3])[1]
    masters={r['MedicineID']:r for r in master}; batches={r['ProductionBatchID']:r for r in mfg}
    zones={}; templates=defaultdict(list); whs=sorted({r['WarehouseID'] for r in warehouse})
    for r in warehouse: zones[(r['WarehouseID'],r['MedicineID'])]=r
    for r in delivery:
        if (r['DestinationWarehouseID'],r['MedicineID']) in zones: templates[(r['OriginPlantID'],r['MedicineID'],r['DestinationWarehouseID'])].append(r)
    # Six distinct SKUs, two routes per batch; ensure all six warehouses represented.
    newm=[];newd=[];used=set()
    for i in range(6):
        targets=(whs[i],whs[(i+1)%6]); candidates=[r for r in mfg[:561] if r['BatchStatus']=='Released' and r['QualityTestStatus']=='Passed' and r['MedicineID'] not in used and all((r['PlantID'],r['MedicineID'],w) in templates for w in targets)]
        if not candidates: raise ValueError('No eligible route template')
        t=rng.choice(candidates); med=masters[t['MedicineID']];used.add(t['MedicineID'])
        order=first+timedelta(days=i%3); begin=order+timedelta(days=2); complete=begin+timedelta(days=7+i%3); release=complete+timedelta(days=3); expiry=addmonths(complete,int(med['ShelfLifeMonths']))
        planned=int(med['StandardBatchSizePacks']); actual=round(planned*rng.uniform(.97,1.02)); reject=max(1,round(actual*rng.uniform(.008,.03))); released=actual-reject
        material=round(actual*float(med['UnitManufacturingCostUSD'])*.70,2); labor=round(actual*float(med['UnitManufacturingCostUSD'])*.13,2); overhead=round(actual*float(med['UnitManufacturingCostUSD'])*.17,2); cost=round(material+labor+overhead,2)
        b=setrow(t,ManufacturingOrderID=f'{prefix}-MO-{i+1:03}',ProductionBatchID=f'{prefix}-B-{i+1:03}',OrderDate=order,PlannedStartDate=begin,PlannedCompletionDate=complete,ActualStartDate=begin,ActualCompletionDate=complete,QualitySampleDate=complete+timedelta(days=1),BatchReleaseDate=release,ExpiryDate=expiry,PlannedQuantityPacks=planned,ActualQuantityPacks=actual,RejectedQuantityPacks=reject,ReleasedQuantityPacks=released,YieldPct=f'{released/actual*100:.2f}',ManufacturingLeadTimeDays=(release-order).days,DelayDays=0,DelayReason='None',LaborCostUSD=f'{labor:.2f}',MaterialCostUSD=f'{material:.2f}',OverheadCostUSD=f'{overhead:.2f}',TotalManufacturingCostUSD=f'{cost:.2f}',CostPerReleasedPackUSD=f'{cost/released:.4f}',DeviationFlag='N',DeviationCategory='None',RecordCreatedTimestampUTC=release.isoformat()+'T12:00:00Z')
        newm.append(b);batches[b['ProductionBatchID']]=b
        for j,w in enumerate(targets):
            t=rng.choice(templates[(b['PlantID'],b['MedicineID'],w)]); idx=2*i+j+1; shipped=released//2 if j==0 else released-released//2; short=round(shipped*.01) if (idx+batch)%5==0 else 0; received=shipped-short; dispatch=release+timedelta(days=1+j); promised=dispatch+timedelta(days=2); delivered=promised+timedelta(days=int((idx+batch)%4==0)); freight=round(shipped*float(t['FreightCostPerPackUSD']),2)
            newd.append(setrow(t,ShipmentID=f'{prefix}-SHP-{idx:03}',ShipmentLineNumber=1,SSCC18=checkdigit(f'0950600199{batch:01}{idx:06}'),ManufacturingOrderID=b['ManufacturingOrderID'],ProductionBatchID=b['ProductionBatchID'],DispatchDate=dispatch,PromisedDeliveryDate=promised,ActualDeliveryDate=delivered,ShippedQuantityPacks=shipped,ReceivedQuantityPacks=received,DamagedQuantityPacks=0,ShortQuantityPacks=short,TransitHours=(delivered-dispatch).days*24,OnTimeDeliveryFlag='Y' if delivered<=promised else 'N',InFullDeliveryFlag='Y' if short==0 else 'N',OTIFFlag='Y' if short==0 and delivered<=promised else 'N',FreightCostUSD=f'{freight:.2f}',FreightCostPerPackUSD=f'{freight/shipped:.4f}',SealNumber=f'{prefix}-SEAL-{idx:03}',TemperatureExcursionFlag='N',DeliveryExceptionReason='None' if short==0 and delivered<=promised else 'Simulated short or late delivery'))
    known={wkey(r) for r in warehouse}; pending=[r for r in delivery if first<=day(r['ActualDeliveryDate'])<=last and dkey(r) not in known] if batch==1 else []
    if batch==1 and len(pending)!=35: raise ValueError(f'Expected 35 pending January shipment lines, found {len(pending)}')
    lastday=first-timedelta(days=1); active={r['WarehouseLotID']:r.copy() for r in warehouse if day(r['SnapshotDate'])==lastday and n(r,'ClosingQuantityPacks')>0}
    carry=len(active)
    if batch==1 and carry!=132: raise ValueError(f'Expected 132 carry lots, found {carry}')
    receipts=defaultdict(list)
    for i,s in enumerate(pending+newd,1):
        template=zones.get((s['DestinationWarehouseID'],s['MedicineID']))
        if not template:
            med=masters[s['MedicineID']]; similar=[r for (w,m),r in zones.items() if w==s['DestinationWarehouseID'] and all(masters[m][k]==med[k] for k in ['StorageMinTempC','StorageMaxTempC'])]
            if not similar: raise ValueError('No compatible storage zone')
            template=similar[0]
        lot=f'{prefix}-LOT-{i:03}'; b=batches[s['ProductionBatchID']]; qty=n(s,'ReceivedQuantityPacks')
        receipts[day(s['ActualDeliveryDate'])].append((setrow(template,WarehouseLotID=lot,InboundShipmentID=s['ShipmentID'],InboundShipmentLineNumber=s['ShipmentLineNumber'],ProductionBatchID=s['ProductionBatchID'],MedicineID=s['MedicineID'],GTIN14=s['GTIN14'],BatchExpiryDate=b['ExpiryDate'],ClosingQuantityPacks=0,QuarantineQuantityPacks=0,AllocatedBinCapacityPacks=max(qty,n(template,'AllocatedBinCapacityPacks'))),qty))
    snapshots=[]; dates=defaultdict(int); d=first
    while d<=last:
        received={}
        for r,qty in receipts[d]: active[r['WarehouseLotID']]=r;received[r['WarehouseLotID']]=qty
        groups=defaultdict(list)
        for lot,r in active.items(): groups[(r['WarehouseID'],r['MedicineID'])].append(lot)
        for k,lots in sorted(groups.items()):
            demand=rng.randint(35,100) if batch==1 else rng.randint(45,120)
            for lot in sorted(lots,key=lambda x:(active[x]['BatchExpiryDate'],x)):
                r=active[lot]; opening=n(r,'ClosingQuantityPacks'); rec=received.get(lot,0); total=opening+rec; expiry=(day(r['BatchExpiryDate'])-d).days
                # Preserve quarantined carry-over stock until expiry; no unverified release.
                quarantine=min(total,n(r,'QuarantineQuantityPacks')); expired=total if expiry<=0 else 0; shipped=0 if expired or rec else min(demand,total-quarantine); demand-=shipped; closing=total-expired-shipped; quarantine=min(quarantine,closing); near=closing>0 and 0<expiry<=90
                status='Expired' if expired else 'Depleted' if closing==0 else 'Quarantined' if quarantine==closing else 'Near expiry' if near else 'Available'
                row=setrow(r,InventorySnapshotID=f'{prefix}-INV-{len(snapshots)+1:07}',SnapshotDate=d,DaysToExpiry=expiry,InventoryStatus=status,OpeningQuantityPacks=opening,ReceivedQuantityPacks=rec,PutawayQuantityPacks=rec,QuarantineQuantityPacks=quarantine,AvailableQuantityPacks=closing-quarantine,ReservedQuantityPacks=0,PickedQuantityPacks=shipped,ShippedQuantityPacks=shipped,TransferInQuantityPacks=0,TransferOutQuantityPacks=0,DamagedQuantityPacks=0,ExpiredQuantityPacks=expired,AdjustmentQuantityPacks=0,ClosingQuantityPacks=closing,StockoutFlag='Y' if closing==0 and not expired else 'N',NearExpiryFlag='Y' if near else 'N',FEFOComplianceFlag='Y',CycleCountPerformedFlag='N',CycleCountVariancePacks=0,DockToStockHours='6.0' if rec else '',OrderPickingAccuracyPct=f'{rng.uniform(97.5,100):.2f}' if shipped else '',WarehouseActivityStatus='Receive and putaway' if rec else 'Expiry disposal pending' if expired else 'Pick and dispatch' if shipped else 'Storage monitoring')
                assert closing==opening+rec-shipped-expired and closing>=0
                snapshots.append(row);dates[d.isoformat()]+=1
                if closing: active[lot]=row
                else: del active[lot]
        d+=timedelta(days=1)
    # Verify new primary keys, exact lineage and shipment quantities before writing.
    allship={dkey(r):r for r in delivery+newd}; assert len(allship)==len(delivery)+len(newd)
    assert len({r['ManufacturingOrderID'] for r in mfg+newm})==len(mfg)+6
    assert len({r['InventorySnapshotID'] for r in warehouse+snapshots})==len(warehouse)+len(snapshots)
    assert len({(r['WarehouseLotID'],r['SnapshotDate']) for r in snapshots})==len(snapshots)
    for b in newm: assert sum(n(s,'ShippedQuantityPacks') for s in newd if s['ProductionBatchID']==b['ProductionBatchID'])<=n(b,'ReleasedQuantityPacks')
    for r in snapshots:
        s=allship[wkey(r)]; assert (r['ProductionBatchID'],r['MedicineID'],r['WarehouseID'])==(s['ProductionBatchID'],s['MedicineID'],s['DestinationWarehouseID'])
    manifest=dict(batch_id=f'R{batch}',period_start=str(first),period_end=str(last),seed=202600+batch,baseline_sha256=hashes,previous_manifest_sha256=previous_hash,counts={NAMES[1]:len(newm),NAMES[2]:len(newd),NAMES[3]:len(snapshots)},carry_lots=carry,pending_original_receipts=len(pending),end_positive_lots=len(active),daily_snapshot_counts=dict(dates),validation='passed',generation_seconds=round(time.perf_counter()-starttime,3))
    if not preview:
        out.mkdir(parents=True,exist_ok=True); lock=out/f'.R{batch}.lock';lock.mkdir()
        tmp=None
        try:
            if dest.exists(): raise FileExistsError(dest)
            tmp=Path(tempfile.mkdtemp(prefix=f'.R{batch}-',dir=out))
            for name,header,rows in zip(NAMES[1:],[ph,dh,wh],[newm,newd,snapshots]):
                with (tmp/name).open('w',encoding='utf-8',newline='') as f:
                    writer=csv.DictWriter(f,fieldnames=header,lineterminator='\n');writer.writeheader();writer.writerows(rows)
            manifest['sha256']={name:digest(tmp/name) for name in NAMES[1:]}
            (tmp/'manifest.json').write_text(json.dumps(manifest,indent=2),encoding='utf-8');(tmp/'READY').write_text(digest(tmp/'manifest.json'),encoding='ascii')
            tmp.rename(dest)
        finally:
            if tmp and tmp.exists(): shutil.rmtree(tmp)
            lock.rmdir()
    print(json.dumps(manifest,indent=2));return manifest

def verify(folder,hashes):
    p=folder/'manifest.json'
    if (folder/'READY').read_text().strip()!=digest(p): raise ValueError('Invalid READY marker')
    m=json.loads(p.read_text());
    if m['baseline_sha256']!=hashes: raise ValueError('Baseline sources changed')
    for name,h in m['sha256'].items():
        if digest(folder/name)!=h: raise ValueError(f'Hash mismatch: {name}')
    return m

def main():
    p=argparse.ArgumentParser();p.add_argument('batch',type=int,choices=[1,2]);p.add_argument('--preview',action='store_true');p.add_argument('--data',type=Path,default=ROOT/'ier_data');p.add_argument('--out',type=Path,default=ROOT/'ier_batches');a=p.parse_args();generate(a.data,a.out,a.batch,a.preview)
if __name__=='__main__': main()
