(()=>{
 function welcome(){
  const key='pl_introduction_v1';
  if(localStorage.getItem(key)||localStorage.getItem('pl_session_token'))return;
  const cards=[['01','Discover local businesses','Search by keyword, district or pincode to find potential customers.'],['02','Keep the right leads','Filter by phone or email. Save unique leads and revisit your local history.'],['03','Start with 1,000 leads','New accounts get a 7-day trial. Verify your mobile to claim your credits.']];
  const screen=document.createElement('dialog');
  screen.id='startHere';
  screen.innerHTML='<style>#startHere{border:0;border-radius:26px;width:min(88vw,390px);box-sizing:border-box;background:radial-gradient(circle at 96% 0%,#69341f,transparent 46%),#10192b;color:#fff;padding:30px 25px;font:16px/1.5 system-ui;box-shadow:0 24px 70px #0006}#startHere::backdrop{background:#080f21db}#startHere h2{font:750 30px/1.13 system-ui;letter-spacing:-1px;color:white;margin:20px 0 12px}#startHere p{color:#cdd8ec;min-height:78px}#startHere strong{font:800 14px system-ui;color:#ff9d59}#startHere button{background:none;color:white;width:100%;border:0;padding:14px;font-weight:650;border-radius:13px}#startHere button:first-of-type{background:#ff842f;color:#151626}#startHere svg{display:block;margin:26px auto;width:105px}</style><strong>PocketLeads PRO</strong><svg viewBox="0 0 100 100" fill="none" stroke="#ff913e" stroke-width="6"><circle cx="46" cy="54" r="39"/><circle cx="46" cy="54" r="22"/><path d="M46 54L92 8M74 26V10M74 26H90" stroke-linecap="round"/></svg><small></small><h2></h2><p></p><button type="button"></button><button type="button">Already a member? Sign in</button>';
  document.body.appendChild(screen);
  let i=0;
  function draw(){const [n,title,body]=cards[i];screen.querySelector('small').textContent=n+' / 03';screen.querySelector('h2').textContent=title;screen.querySelector('p').textContent=body;screen.querySelector('button').textContent=i===2?'Claim 1,000 Free Leads':'Continue →';}
  function close(){screen.close();screen.remove();}
  screen.querySelector('button').onclick=()=>{if(i<2){i++;draw();return;}close();window.open('https://pocketleads-edge.samimn7890.workers.dev/trial','_blank','noopener');};
  screen.querySelector('button:last-child').onclick=close;
  draw();screen.showModal();localStorage.setItem(key,'1');
 }
 if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',welcome);else welcome();
})();
