using System;
using System.Collections.Generic;
using System.Text;

namespace H.Pipes.Bidirectional
{
    /// <summary>
    /// 远程调用异常
    /// </summary>
    [Serializable]
    public class RemoteException : Exception
    {
        public RemoteException() { }
        public RemoteException(string message) : base(message) { }
        public RemoteException(string message, Exception innerException) : base(message, innerException) { }
        protected RemoteException(
            System.Runtime.Serialization.SerializationInfo info,
            System.Runtime.Serialization.StreamingContext context) : base(info, context) { }
    }
}
