"""Tracker choice does not imply a universal native tracker API."""
import json
from pathlib import Path

def install(app,admin):
    from fastapi import Depends
    @app.get('/api/sites/catalog',dependencies=[Depends(admin)])
    def catalog():
        data=json.loads(Path(__file__).with_name('tracker_catalog.json').read_text(encoding='utf-8'))
        data['items'].insert(0,{'id':'mteam','name':'馒头 M-Team','homepage':'https://kp.m-team.cc/','language':'zh-CN','type':'private','aliases':['馒头','m-team']})
        return data|{'protocols':[{'id':'mteam','label':'馒头原生API'},{'id':'torznab','label':'Prowlarr / Jackett · Torznab'},{'id':'rss','label':'站点RSS缓存'}], 'note':'目录用于选站和官方登录跳转，不限制自定义站点。观众等通过自有Prowlarr/Jackett的Torznab接口接入；站点首页不是检索API。未授权站点不会自动尝试登录或下载。'}
