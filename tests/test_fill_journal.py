import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from trading.fill_journal import FillJournal


class FillEvidenceTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.journal = FillJournal(Path(directory.name) / 'fills.sqlite3')

    def save(self, specs):
        rows, raw = [], []
        for ts, (tid, oid, side, qty, price, client, fee) in enumerate(specs, 1):
            rows.append(dict(id=tid, side=side, amount=qty, price=price, timestamp_ms=ts,
                             reduce_only=side == 'sell'))
            raw.append(dict(id=tid, order=oid, clientOrderId=client,
                            fee={'cost': fee, 'currency': 'USDT'} if fee is not None else {}))
        self.journal.capture(rows, raw)
        return rows

    def test_partial_fills_unknown_external_mixed_exits_and_restart(self):
        self.journal.order({'id': 'a'}, 'first_entry', '首仓')
        self.journal.order({'id': 'b'}, 'exit', 'WS ATR')
        specs = [('1','a','buy',0.3,100,None,0.01), ('2','a','buy',0.7,102,None,0.02),
                 ('3','b','sell',0.4,104,None,0.01), ('4','external','sell',0.6,105,None,0.02)]
        self.save(specs[:3])
        self.assertEqual(list(self.journal.cycles()), [])
        self.journal = FillJournal(self.journal.path)
        rows = self.save(specs)
        self.save(specs)
        self.assertEqual(rows[-2]['order_attribution']['reason'], 'WS ATR')
        self.assertEqual(rows[-1]['order_attribution']['status'], 'unmatched')
        cycle, = self.journal.cycles()
        self.assertEqual(cycle['fills'], ['1','2','3','4'])
        self.assertEqual(cycle['avg_exit_price'], Decimal('104.6'))
        self.assertEqual(cycle['gross_quote_pnl'], Decimal('3.2'))
        self.assertEqual(cycle['fees'], {'USDT': Decimal('0.06')})

    def test_trigger_requires_client_or_execution_order_identity(self):
        self.journal.order({'id':'123','triggerExecutionOrderId':'555'}, 'protective_exit',
                           '保本', 't-martin-aa', 99.0, conditional=True)
        rows = self.save([('1','123','sell',1,98,None,None), ('2','555','sell',1,98,None,0),
                          ('3','somechild','sell',1,97,'t-martin-aa',0.1)])
        self.assertEqual([r['order_attribution']['status'] for r in rows],
                         ['unmatched','matched','matched'])
        self.assertEqual(rows[2]['order_attribution']['target_price'], 99.0)
        self.assertIsNone(rows[0]['fill_fees'])
        self.assertEqual(rows[1]['fill_fees'], {'USDT':'0'})
        self.assertEqual(list(self.journal.cycles()), [])

    def test_conflicting_order_and_client_evidence_stays_ambiguous(self):
        self.journal.order({'id':'a','clientOrderId':'t-martin-x'}, 'exit','timeout')
        self.journal.order({'id':'b','clientOrderId':'t-martin-y'}, 'exit','stop')
        row, = self.save([('1','a','sell',1,1,'t-martin-y',0)])
        self.assertEqual(row['order_attribution']['status'], 'ambiguous')

    def test_fill_without_an_id_breaks_a_cycle(self):
        self.journal.order({'id':'x'}, 'first_entry', '首仓')
        self.save([('1','x','buy',1,1,None,0), ('','u','sell',0.2,2,None,0),
                   ('3','v','sell',1,2,None,0)])
        self.assertEqual(list(self.journal.cycles()), [])

    def test_late_fee_is_enriched_without_duplicating_a_fill(self):
        self.journal.order({'id':'a'}, 'first_entry', '首仓')
        self.save([('1','a','buy',1,1,None,None), ('2','z','sell',1,2,None,None)])
        self.assertFalse(next(self.journal.cycles())['fees_complete'])
        self.save([('1','a','buy',1,1,None,0.1), ('2','z','sell',1,2,None,0.2)])
        self.save([('1','a','buy',1,1,None,None), ('2','z','sell',1,2,None,None)])
        cycle, = self.journal.cycles()
        self.assertTrue(cycle['fees_complete'])
        self.assertEqual(cycle['fees'], {'USDT': Decimal('0.3')})

    def test_disjoint_pages_never_finish_a_cycle(self):
        self.journal.order({'id':'x'}, 'first_entry', '首仓')
        self.save([('1','x','buy',1,1,None,0)])
        self.save([('4','orphan','sell',1,2,None,0)])
        self.assertEqual(list(self.journal.cycles()), [])
