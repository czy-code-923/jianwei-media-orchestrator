"""Explicit subscription edits may refill old gaps; polling never cancels intent."""
from . import media

SELECTION_KEYS=('start_episode','subscription_mode','collection_only','quality','upgrade_quality','source_mode','site_ids')

def edit_policy(old,identity,policy):
    value=dict(policy);refill=bool(value.pop('refill_cancelled',False))
    before=(old or {}).get('policy',{})
    changed=not old or old['identity']!=identity or any(before.get(k)!=value.get(k) for k in SELECTION_KEYS)
    value['_selection_revision']=int(before.get('_selection_revision',0))+(1 if changed or refill else 0)
    return value

def cancelled_is_current(last,subscription):
    revision=int(subscription['policy'].get('_selection_revision',0))
    if not revision:return True  # Unedited legacy cancellations remain respected.
    previous=last['policy']
    return previous.get('_subscription_id')==str(subscription['id']) and int(previous.get('_selection_revision',0))>=revision

def mapped_versions(c,identity):
    return c.execute("SELECT r.* FROM resources r LEFT JOIN connectors a ON a.id=r.connector_id WHERE r.asset_key=%s AND r.available AND r.retired_at IS NULL AND (r.expires_at IS NULL OR r.expires_at>now()) AND r.verified_at IS NOT NULL AND r.emby_item_id<>'' AND (r.connector_id IS NULL OR a.enabled)", (media.asset_key(identity),)).fetchall()

def sufficient(rows,policy):
    return bool(rows) and (not policy.get('upgrade_quality') or max(media.resolution_rank(r['labels'].get('resolution','unknown')) for r in rows)>=media.resolution_rank(policy.get('quality','2160p')))
