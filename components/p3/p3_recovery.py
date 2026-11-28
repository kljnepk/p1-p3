"""P3 R005: local laboratory reconciliation atop unchanged P3 R002 core.

Trust: source and target processes, authenticated controller, durable SQLite.
This is not distributed consensus, not Byzantine proof, not a hardened service.
No automatic release on a timeout or missing response.

The key invariant: once the target atomically seals a terminal NO_DELIVERY,
no later delivery for the same transaction is admitted. Only then may the source
reclaim an OUTBOX unit, with a receipt bound to its source bundle digest.
"""
from __future__ import annotations
import json
from pathlib import Path
from typing import Callable

import p3_runtime as rt

PROOF_SCHEMA = 'P3_R005_TARGET_NO_DELIVERY_1'
STATUS_SCHEMA = 'P3_R005_TX_STATUS_1'


def abort_proof(params: dict, bundle_digest: str) -> dict:
    rt.require(type(bundle_digest) is str and len(bundle_digest) == 64 and all(c in '0123456789abcdef' for c in bundle_digest), 'INVALID_BUNDLE_DIGEST')
    core = {'schema': PROOF_SCHEMA, 'txn_id': rt.ident(params['txn_id']),
            'relation_id': rt.ident(params['relation_id']), 'q': rt.integer(params['q'], 1, 256),
            'generation': rt.integer(params['generation'], 1, 2**63 - 1), 'bundle_digest': bundle_digest,
            'status': 'ABORTED_NO_DELIVERY'}
    return dict(core, proof_digest=rt.digest(core))


def validate_proof(proof: dict, params: dict, bundle: dict) -> None:
    rt.fields(proof, {'schema','txn_id','relation_id','q','generation','bundle_digest','status','proof_digest'})
    rt.require(proof == abort_proof(params, bundle['digest']), 'ABORT_PROOF_MISMATCH')


class RecoveryModel(rt.Model):
    """R002 local model with additive terminal-abort and inspection operations.

    No old R002 model files or databases are modified. New experiments must be
    initialized in new directories, with this class from their first operation.
    """
    def observe_tx(self, txid: str) -> dict:
        row = self.txrow(txid)
        if row is None:
            return {'schema': STATUS_SCHEMA, 'txn_id': rt.ident(txid), 'exists': False}
        return {'schema': STATUS_SCHEMA, 'txn_id': rt.ident(txid), 'exists': True,
                'state': row['state'], 'params': json.loads(row['params']),
                'bundle': json.loads(row['bundle']) if row['bundle'] is not None else None,
                'result': json.loads(row['result']) if row['result'] is not None else None}

    def seal_no_delivery(self, txid: str, bundle_digest: str) -> dict:
        rt.require(self.role == 'target', 'TARGET_ONLY')
        with rt.transaction(self.db):
            row = self.txrow(txid)
            rt.require(row is not None, 'UNKNOWN_TRANSACTION')
            params = json.loads(row['params'])
            new_proof = abort_proof(params, bundle_digest)
            if row['state'] == 'DELIVERED':
                rt.require(row['result'] is not None, 'DELIVERED_WITHOUT_RECEIPT')
                return json.loads(row['result'])
            if row['state'] == 'ABORTED':
                if row['result'] is not None:
                    rt.require(json.loads(row['result']) == new_proof, 'TX_PROOF_CONFLICT')
                else:
                    self.db.execute('UPDATE tx SET result=? WHERE txn_id=?', (rt.canonical(new_proof), txid))
                    self.event('RECOVERY_ABORT_SEALED', new_proof)
                return new_proof
            rt.require(row['state'] in {'PREPARED', 'INVALIDATED'}, 'TARGET_NOT_CANCELABLE')
            self.db.execute("UPDATE tx SET state='ABORTED',result=? WHERE txn_id=?", (rt.canonical(new_proof), txid))
            self.event('RECOVERY_ABORT_SEALED', new_proof)
            return new_proof

    def release_outbox(self, txid: str, proof: dict) -> dict:
        rt.require(self.role == 'source', 'SOURCE_ONLY')
        with rt.transaction(self.db):
            row = self.txrow(txid)
            rt.require(row is not None and row['bundle'] is not None, 'SOURCE_BUNDLE_MISSING')
            bundle = json.loads(row['bundle'])
            params = json.loads(row['params'])
            # The seal records the target's revision, which may differ from the source's.
            target_view = dict(params, generation=params.get("target_generation", params["generation"]))
            validate_proof(proof, target_view, bundle)
            if row['state'] == 'ABORTED':
                rt.require(row['result'] == rt.canonical(proof), 'SOURCE_ABORT_PROOF_CONFLICT')
                return {'txn_id':txid, 'status':'RESTORED','q':bundle['q'], 'digest':bundle['digest']}
            rt.require(row['state'] == 'OUTBOX', 'CANNOT_RELEASE_NOT_OUTBOX')
            count = self.db.execute("SELECT COUNT(*) FROM items WHERE txn_id=? AND state='OUTBOX'", (txid,)).fetchone()[0]
            rt.require(count == bundle['q'], 'OUTBOX_COUNT_MISMATCH')
            self.db.execute("UPDATE items SET state='AVAILABLE',txn_id=NULL WHERE txn_id=? AND state='OUTBOX'", (txid,))
            self.db.execute("UPDATE tx SET state='ABORTED',result=? WHERE txn_id=?", (rt.canonical(proof), txid))
            self.event('RECOVERY_OUTBOX_RELEASED', {'txn_id':txid,'q':count,'digest':bundle['digest'], 'target_proof_digest':proof['proof_digest']})
            return {'txn_id':txid, 'status':'RESTORED','q':count,'digest':bundle['digest']}

    def dispatch(self, op: str, p: dict, admin: bool) -> dict | list:
        if op == 'r005.observe_tx':
            rt.fields(p, {'txn_id'})
            return self.observe_tx(rt.ident(p['txn_id']))
        if op == 'r005.seal_no_delivery':
            rt.fields(p, {'txn_id', 'bundle_digest'})
            return self.seal_no_delivery(rt.ident(p['txn_id']),p['bundle_digest'])
        if op == 'r005.release_outbox':
            rt.fields(p, {'txn_id', 'proof'})
            return self.release_outbox(rt.ident(p['txn_id']),p['proof'])
        return super().dispatch(op,p,admin)


class RecoveryCoordinator(rt.Coordinator):
    """Coordinator with explicit recover; remote() must be trusted and can raise OSError.

    Caller supplies remote transport; local tests supply in-process transport. No
    automatic conversion from timeout to ABORTED/DONE. Called ONLY for existing tx.
    """
    def __init__(self, folder: Path, peers: dict, remote_func: Callable):
        self.remote_func = remote_func
        super().__init__(folder,peers)

    def remote(self, role: str, op: str, p: dict):
        return self.remote_func(role,op,p)

    @staticmethod
    def _validate_observation(observation: dict, txid: str, plan: dict, role: str) -> None:
        rt.fields(observation, {'schema','txn_id','exists'}, {'state','params','bundle','result'})
        rt.require(observation['schema']==STATUS_SCHEMA and observation['txn_id']==txid and observation['exists'] is True,
                   'MISSING_REMOTE_TX_RECORD')
        p=observation['params']
        rt.fields(p, {'txn_id','relation_id','group_id','profile','q','generation'}, {'target_generation'})
        ref=plan[role]
        expected = {'txn_id': txid, 'relation_id': plan['relation_id'], 'group_id': ref['group_id'],
                    'profile': plan['profile'], 'q': plan['q'], 'generation': ref['generation']}
        if role == 'source' and ('channel' in ref or 'masks' in ref or 'target_generation' in p):
            expected['target_generation'] = plan['target']['generation']
        rt.require(p == expected, 'REMOTE_TX_PLAN_MISMATCH')

    @staticmethod
    def _verified_bundle(source: dict, txid: str, plan: dict) -> dict:
        bundle=source['bundle']
        rt.fields(bundle, {'txn_id','relation_id','status','q','profile','items','digest'})
        rt.require(bundle['txn_id']==txid and bundle['relation_id']==plan['relation_id']
                   and bundle['q']==plan['q'] and bundle['profile']==plan['profile']
                   and bundle['status']=='OUTBOX', 'SOURCE_BUNDLE_WRONG_TX')
        rt.check_bundle(bundle['items'],plan['profile'],plan['q'])
        rt.require(bundle['digest']==rt.digest(bundle['items']), 'SOURCE_BUNDLE_DIGEST_MISMATCH')
        return bundle

    def _close_done(self, txid: str, plan: dict, src: dict, trg: dict, bundle: dict):
        receipt=trg['result']
        expected={'txn_id':txid,'relation_id':plan['relation_id'],'status':'DELIVERED',
                  'q':plan['q'],'digest':bundle['digest']}
        rt.require(trg['state']=='DELIVERED' and receipt==expected,'TARGET_RECEIPT_MISMATCH')
        if src['state']=='OUTBOX':
            answer=self.remote('source','finalize',{'txn_id':txid,'receipt':receipt})
            rt.require(answer == dict(receipt,status='EXPORTED'),'SOURCE_FINALIZATION_MISMATCH')
        else:
            rt.require(src['state']=='EXPORTED' and src['result']==dict(receipt,status='EXPORTED'),
                       'SOURCE_NOT_FINALIZED_AS_EXPECTED')
        outcome={'txn_id':txid,'status':'DONE','q':plan['q'],
                 'cargo_ids':[x['cargo_id'] for x in bundle['items']], 'digest':bundle['digest'],
                 'recovered':True}
        self.change(txid,'DONE',receipt=rt.canonical(receipt),result=rt.canonical(outcome),reason=None)
        return outcome

    def recover(self, txid: str, checkpoint: str | None = None) -> dict:
        """One recover attempt. checkpoint only simulates post-seal crash in local tests."""
        rt.require(checkpoint in {None,'AFTER_TARGET_SEAL','AFTER_SOURCE_RELEASE'}, 'INVALID_CHECKPOINT')
        row=self.row(txid)
        if row['stage'] in {'DONE','ABORTED'}:
            return json.loads(row['result'])
        plan=json.loads(row['plan'])
        rt.check_plan(plan)
        try:
            source=self.remote('source','r005.observe_tx',{'txn_id':txid})
            target=self.remote('target','r005.observe_tx',{'txn_id':txid})
            self._validate_observation(source,txid,plan,'source')
            self._validate_observation(target,txid,plan,'target')
            if source['state'] not in {'OUTBOX','EXPORTED','ABORTED'}:
                return {'txn_id':txid,'status':'PENDING','reason':'SOURCE_NOT_OUTBOX','source_state':source['state']}
            bundle=self._verified_bundle(source,txid,plan)
            if target['state']=='DELIVERED':
                return self._close_done(txid,plan,source,target,bundle)
            if source['state']=='EXPORTED':
                return {'txn_id':txid,'status':'PENDING','reason':'SOURCE_EXPORTED_TARGET_NOT_DELIVERED'}
            if target['state'] not in {'PREPARED','INVALIDATED','ABORTED'}:
                return {'txn_id':txid,'status':'PENDING','reason':'TARGET_STATE_UNRESOLVED'}
            proof = self.remote('target','r005.seal_no_delivery',
                                {'txn_id':txid,'bundle_digest':bundle['digest']})
            if proof.get('status')=='DELIVERED':
                current=self.remote('target','r005.observe_tx',{'txn_id':txid})
                self._validate_observation(current,txid,plan,'target')
                return self._close_done(txid,plan,source,current,bundle)
            validate_proof(proof,target['params'],bundle)
            if checkpoint=='AFTER_TARGET_SEAL':
                return {'txn_id':txid,'status':'PENDING','reason':'INJECTED_STOP_AFTER_TARGET_SEAL'}
            restored=self.remote('source','r005.release_outbox',{'txn_id':txid,'proof':proof})
            rt.require(restored=={'txn_id':txid,'status':'RESTORED','q':bundle['q'],'digest':bundle['digest']},
                       'SOURCE_RESTORE_MISMATCH')
            if checkpoint=='AFTER_SOURCE_RELEASE':
                return {'txn_id':txid,'status':'PENDING','reason':'INJECTED_STOP_AFTER_SOURCE_RELEASE'}
            result={'txn_id':txid,'status':'ABORTED_RECOVERED', 'q':plan['q'], 'digest':bundle['digest'],
                    'reason':'TARGET_TERMINAL_NO_DELIVERY', 'returned_to_source':True}
            self.change(txid,'ABORTED',result=rt.canonical(result),reason=result['reason'])
            return result
        except OSError:
            return {'txn_id':txid,'status':'PENDING','reason':'NO_CONFIRMED_REMOTE_REPLY'}
        except rt.Refusal as exc:
            return {'txn_id':txid,'status':'PENDING','reason':exc.code}
