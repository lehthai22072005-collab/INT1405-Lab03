from collections import deque
import copy
import queue
import random
import threading
import time
if __package__:
    from .core import Engine,LabError,integer
else:
    from core import Engine,LabError,integer


def precedes(a,b):return all(x<=y for x,y in zip(a,b)) and a!=b

def relation(a,b):
    if a==b:return 'EQUAL'
    if precedes(a,b):return 'BEFORE'
    if precedes(b,a):return 'AFTER'
    return 'CONCURRENT'


class ClockThread(threading.Thread):
    def __init__(self,index,commands,mailboxes,output):
        super().__init__(daemon=True,name=f'P{index}')
        self.index,self.commands,self.mailboxes,self.output=index,commands,mailboxes,output

    def run(self):
        lamport=0;vector=[0,0,0];history=[]
        while True:
            cmd,reply=self.commands.get()
            op=cmd['op']
            if op=='stop':reply.put({});return
            if op=='state':
                reply.put(dict(lamport=lamport,vector=list(vector),queued=self.mailboxes[self.index].qsize(),history=list(history)));continue
            event=dict(actor=f'P{self.index}',kind=op.upper(),at=time.time(),before=list(vector))
            if op=='receive':
                try:message=self.mailboxes[self.index].get_nowait()
                except queue.Empty:reply.put(dict(error='Queue trống, chưa có thông điệp để nhận.'));continue
                event.update(message=message['id'],source=f"P{message['source']}",incoming=message['vector'],comparison=relation(vector,message['vector']))
                lamport=max(lamport,message['lamport'])+1
                vector=[max(a,b) for a,b in zip(vector,message['vector'])];vector[self.index]+=1
            else:
                lamport+=1;vector[self.index]+=1
                if op=='send':
                    target=cmd['target']
                    message=dict(id=cmd['id'],source=self.index,target=target,lamport=lamport,vector=list(vector))
                    self.mailboxes[target].put(copy.deepcopy(message))
                    event.update(message=message['id'],target=f'P{target}')
            event.update(lamport=lamport,vector=list(vector))
            history.append(event);history=history[-60:]
            self.output.put(event)
            reply.put(event)


class Lab(Engine):
    config=dict(number=3,title='Logical Clock Simulator',subtitle='3 thread · Queue · Lamport & Vector Clock',port=5103,
        scenarios=[['causal','01 · Gửi → nhận'],['concurrent','02 · Hai sự kiện đồng thời'],['random','03 · Chạy ngẫu nhiên']],
        fields=[dict(name='node',label='Tiến trình',type='select',options=['P0','P1','P2']),dict(name='target',label='Đích gửi',type='select',options=['P1','P2','P0']),dict(name='a',label='Event A (số thứ tự)',type='number',value=1),dict(name='b',label='Event B',type='number',value=2)],
        actions=[['local','Local event'],['send','Gửi message'],['receive','Nhận queue'],['compare','So sánh A/B'],['reset','Reset']],
        note='So sánh vector trước khi merge. Concurrent chỉ nói chưa có quan hệ nhân quả; không tự đồng nghĩa xung đột dữ liệu.')

    def __init__(self):super().__init__();self.reset()

    def close(self):
        if hasattr(self,'workers'):
            for i in range(3):
                try:self.command(i,dict(op='stop'))
                except LabError:pass
            for worker in self.workers:worker.join(1)

    def reset(self):
        self.close();self.events.clear();self.last={};self.links=[];self.sequence=0
        self.commands=[queue.Queue() for _ in range(3)];self.mailboxes=[queue.Queue() for _ in range(3)];self.output=queue.Queue()
        self.workers=[ClockThread(i,self.commands[i],self.mailboxes,self.output) for i in range(3)]
        for worker in self.workers:worker.start()

    def command(self,index,data):
        reply=queue.Queue(maxsize=1);self.commands[index].put((data,reply))
        try:result=reply.get(timeout=3)
        except queue.Empty:raise LabError('Worker không phản hồi.')
        if 'error' in result:raise LabError(result['error'])
        return result

    def step(self,op,node,target=None):
        if node not in range(3):raise LabError('Tiến trình không hợp lệ.')
        if op=='send' and (target not in range(3) or node==target):raise LabError('Chọn hai tiến trình khác nhau.')
        event=self.command(node,dict(op=op,target=target,id=f'm{self.sequence+1}'))
        emitted=self.output.get(timeout=2)
        self.sequence+=1;emitted['id']=self.sequence
        emitted['message_text']=f"E{self.sequence} · {emitted['kind']} | L={emitted['lamport']} | V={emitted['vector']}"
        if emitted.get('comparison')=='CONCURRENT':emitted['message_text']+=' | CONCURRENT DETECTED (so sánh trước merge)'
        print(f"[{emitted['actor']}] {emitted['message_text']}",flush=True)
        self.events.append(dict(at=emitted['at'],actor=emitted['actor'],kind=emitted['kind'],message=emitted['message_text'],detail=emitted))
        if op=='send':self.links=[dict(source=f'P{node}',target=f'P{target}',label=event['message'])]
        return emitted

    def action(self,action,data):
        if action=='reset':self.reset();return dict(message='Đã reset 3 đồng hồ về 0.')
        if action=='causal':
            self.reset();self.step('local',0);self.step('send',0,1);return self.step('receive',1)
        if action=='concurrent':
            self.reset();a=self.step('local',0);b=self.step('local',2)
            self.step('send',0,2);received=self.step('receive',2)
            return dict(message='Hai local event concurrent; P2 tự phát hiện khi nhận vector từ P0, trước khi merge.',relation=relation(a['vector'],b['vector']),a=a,b=b,received=received)
        if action=='random':
            results=[]
            for _ in range(15):
                node=random.randrange(3);op=random.choice(['local','send','receive'])
                if op=='receive' and self.mailboxes[node].empty():op='local'
                target=random.choice([i for i in range(3) if i!=node])
                results.append(self.step(op,node,target))
            return dict(message='Đã chạy 15 sự kiện ngẫu nhiên bằng 3 worker thread.',events=results)
        if action=='compare':
            a=integer(data,'a',low=1,high=100000);b=integer(data,'b',low=1,high=100000)
            events={e['detail']['id']:e['detail'] for e in self.events if 'id' in e.get('detail',{})}
            if a not in events or b not in events:raise LabError('Event không có trong lịch sử hiện tại.')
            return dict(relation=relation(events[a]['vector'],events[b]['vector']),a=events[a],b=events[b])
        if action in ['local','send','receive']:
            try:node=int(str(data.get('node','P0'))[1:]);target=int(str(data.get('target','P1'))[1:])
            except ValueError:raise LabError('Tiến trình không hợp lệ.')
            return self.step(action,node,target)
        raise LabError('Thao tác không hợp lệ.')

    def snapshot(self):
        nodes=[]
        for i in range(3):
            detail=self.command(i,dict(op='state'));nodes.append(dict(id=f'P{i}',label=f'P{i}',online=self.workers[i].is_alive(),detail=detail))
        return dict(nodes=nodes,events=list(self.events),result=self.last,links=self.links)
