"""迭代 6 版本中心：GitOps 发布注册表 + 运行时权重 + 服务端灰度路由。

与 ``governance`` / ``experience_center`` 同构的深模块：状态机与"失败→HTTP 状态码"
只写在 ``contracts.py``，角色→动作的授权只写在 ``grants.py``，HTTP 层与两个账本适配器
（内存 / PostgreSQL）消费同一套规则。发布状态机的合法弧把"权重只能在门控通过与
签批之后变化"钉死在代码里：``gated → approved → canary → stable``，回退走
``canary → rolled_back``，一切越界都是 409。
"""
