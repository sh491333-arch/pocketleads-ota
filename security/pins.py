import os,base64
from pathlib import Path
pins=[os.environ.get('PL_PIN_'+key,'').strip() for key in ('PRIMARY','BACKUP')]
if not any(pins):
 p=Path('app/src/customer/res/xml/network_security_config.xml')
 p.parent.mkdir(parents=True,exist_ok=True)
 p.write_text('<network-security-config><base-config cleartextTrafficPermitted="false"><trust-anchors><certificates src="system"/></trust-anchors></base-config></network-security-config>')
 print('Using Android system HTTPS trust')
 raise SystemExit(0)
if len(set(pins))!=2 or not all(len(base64.b64decode(v,validate=True))==32 for v in pins):
 raise SystemExit('Set two distinct verified Worker SHA256 SPKI pins in GitHub secrets')
from datetime import datetime,timezone,date
expiry=os.environ.get("PL_PIN_EXPIRATION","").strip()
if expiry:
 d=date.fromisoformat(expiry)
 if d.isoformat()!=expiry or d<=datetime.now(timezone.utc).date():raise SystemExit("Use a future PL_PIN_EXPIRATION YYYY-MM-DD")
attr=(' expiration="%s"'%expiry) if expiry else ""
p=Path('app/src/customer/res/xml/network_security_config.xml')
p.parent.mkdir(parents=True,exist_ok=True)
p.write_text("""<?xml version="1.0" encoding="utf-8"?>
<network-security-config>
 <base-config cleartextTrafficPermitted="false"><trust-anchors><certificates src="system"/></trust-anchors></base-config>
 <domain-config cleartextTrafficPermitted="false">
  <domain includeSubdomains="false">pocketleads-edge.samimn7890.workers.dev</domain>
  <pin-set%s><pin digest="SHA-256">%s</pin><pin digest="SHA-256">%s</pin></pin-set>
 </domain-config>
</network-security-config>
"""%tuple([attr]+pins))
