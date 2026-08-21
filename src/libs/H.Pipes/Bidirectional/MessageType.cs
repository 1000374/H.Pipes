using System;
using System.Collections.Generic;
using System.Text;

namespace H.Pipes.Bidirectional
{
    /// <summary>
    /// 消息类型枚举
    /// </summary>
    public enum MessageType
    {
        None = 0,
        Request = 1,
        Response = 2,
        Error = 3,
        Heartbeat = 4
    }
}
