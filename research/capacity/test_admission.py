import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier

from admission_model import Admission, Blocked, Evidence, Intent, Snapshot, initialize_empty_fixture

markets = ('BTC','ETH','ZEC','DOGE','LINK','TRX','AVAX')
s = Snapshot('paper:0', 100, 150, 119359019, 20, 0, 20, frozenset(), frozenset(), True)
def intent(k, cost=30000000):
    return Intent(s.account, str(k), markets[k], 'long' if k%2 else 'short', 'key'+str(k),cost,10,140)

class Cases(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path=Path(tmp.name)/'account.db'
        initialize_empty_fixture(self.path,s.account)
        self.restart()

    def restart(self):
        self.a=Admission(self.path,lambda:110)

    def race(self,n,cost,expected):
        barrier=Barrier(n)
        def run(k):
            a=Admission(self.path,lambda:110)
            barrier.wait(timeout=5)
            try:
                a.reserve(s,intent(k,cost))
                return True
            except Blocked:
                return False
        with ThreadPoolExecutor(n) as pool:
            self.assertEqual(sum(pool.map(run,range(n))),expected)

    def test_five(self):
        self.race(5,30000000,3)

    def test_seven(self):
        self.race(7,30000000,3)

    def test_seven_fit(self):
        self.race(7,16000000,7)

    def test_planner_example(self):
        # Margin-only arithmetic from the simultaneous long fixture, not real quotes.
        amounts=(29800000,29856000,100000000,101000000,100800000,100800000,101400000)
        admitted=[]
        for k,amount in enumerate(amounts):
            try:
                self.a.reserve(s,replace(intent(k,amount),side='long'))
                admitted.append(k)
            except Blocked:
                pass
        self.assertEqual(admitted,[0,1])
        self.assertEqual(sum(amounts),563656000)

    def test_two_markets_cannot_claim_last_pair_of_slots(self):
        self.a.reserve(replace(s,open_orders=18),intent(2))
        self.restart()
        self.assertRaises(Blocked,self.a.reserve,replace(s,open_orders=18),intent(3))

    def test_single_large(self):
        self.race(7,101455166,1)

    def test_unknown_restart_lag_and_final(self):
        i=intent(0,100000000)
        self.a.reserve(s,i)
        self.restart()
        self.assertRaises(Blocked,self.a.reserve,s,intent(1))
        self.a.record_unknown_before_send(s,i)
        self.restart()
        self.assertRaises(Blocked,self.a.record_unknown_before_send,s,i)
        self.assertRaises(Blocked,self.a.reserve,s,intent(1))
        fresh=replace(s,height=104)
        proof=Evidence(i,103,True,4,4,True)
        for bad in (dict(height=100),dict(final=False),dict(complete_history=False),dict(closed_lots=3),
                    dict(intent=replace(i,side='long')),dict(intent=replace(i,client_key='other')),
                    dict(intent=replace(i,account='paper:1')),dict(intent=replace(i,market='other'))):
            self.assertRaises(Blocked,self.a.reconcile_closed,fresh,replace(proof,**bad))
        self.assertRaises(Blocked,self.a.reconcile_closed,s,proof)
        self.assertRaises(Blocked,self.a.reserve,fresh,intent(1))
        self.a.reconcile_closed(fresh,proof)
        self.assertRaises(Blocked,self.a.reconcile_closed,fresh,proof)
        self.assertRaises(Blocked,self.a.reserve,s,intent(1))
        self.assertRaises(Blocked,self.a.reserve,fresh,i)
        self.a.reserve(fresh,intent(1))

    def test_partial_or_open(self):
        i=intent(0)
        self.a.reserve(s,i)
        self.a.record_unknown_before_send(s,i)
        pos=frozenset({'BTC'})
        fresh=replace(s,height=110,positions=pos,covered=pos,open_orders=1)
        self.assertRaises(Blocked,self.a.reconcile_closed,fresh,Evidence(i,108,True,10,10,True))
        self.assertRaises(Blocked,self.a.reserve,fresh,intent(1))

    def test_fresh_recheck(self):
        i=intent(6)
        self.a.reserve(s,i)
        for bad in (dict(free=0),dict(free=29999999),dict(verified=False),dict(stateful=None),
                    dict(open_orders=20),dict(open_orders=19),dict(replacements_pending=1),
                    dict(short_term_free=0),dict(expires=110),dict(account='paper:1'),
                    dict(positions=frozenset({'BTC'}))):
            self.assertRaises(Blocked,self.a.record_unknown_before_send,replace(s,**bad),i)
        self.a.record_unknown_before_send(replace(s,open_orders=18,free=30000000),i)

    def test_duplicates(self):
        i=intent(1)
        self.a.reserve(s,i)
        for other in (i,replace(i,side='short',signal='2',client_key='x'),replace(intent(4),client_key=i.client_key)):
            self.assertRaises(Blocked,self.a.reserve,s,other)

    def test_covered_slots(self):
        pos=frozenset(markets[:5])
        snap=replace(s,open_orders=5,positions=pos,covered=pos,stateful=13)
        self.a.reserve(snap,intent(5))
        self.assertRaises(Blocked,self.a.reserve,snap,intent(6))
        self.a.reserve(replace(snap,stateful=14),intent(6))

    def test_missing_db(self):
        no_store=Admission(self.path.with_name('absent.db'),lambda:110)
        self.assertRaises(sqlite3.OperationalError,no_store.reserve,s,intent(3))

    def test_protection_is_outside_admission(self):
        # A proposed dispatcher, NOT the production client. No user-provided
        # "reduceOnly" flag is used to classify a risk-increasing order.
        output=[]
        def dispatch(action):
            if action in ('verified_exit','stop_repair','yellow_replace'):
                output.append(action)
            else:
                self.a.reserve(replace(s,open_orders=20),intent(0))
        self.assertRaises(Blocked,dispatch,'entry')
        with sqlite3.connect(self.path) as db:
            db.execute("BEGIN EXCLUSIVE")
            for action in ('verified_exit','stop_repair','yellow_replace'):
                dispatch(action)
        db.close()
        self.assertEqual(output,['verified_exit','stop_repair','yellow_replace'])

if __name__=='__main__':
    unittest.main()
