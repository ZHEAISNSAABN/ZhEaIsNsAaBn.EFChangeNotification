using System;

namespace ZhEaIsNsAaBn
{
    using System.Collections.Generic;
    using System.Data;
    using System.Data.Sql;
    using System.Data.SqlClient;
    using System.Data.SqlTypes;
    using System.Linq;
    using System.Linq.Expressions;
    using System.Threading;
    using System.Threading.Tasks;
    using System.Xml;
    using System.Data.SqlClient;

    using Microsoft.EntityFrameworkCore;

    using ZhEaIsNsAaBn.EFChangeNotification;
    using ZhEaIsNsAaBn.Exceptions;
    using ZhEaIsNsAaBn.Extensions;

    public class EntityChangeNotification<TEntity, TDbContext>
           : IDisposable
           where TDbContext : DbContext, new()
           where TEntity : class, new()
    {
        private readonly ITry @try;

        private readonly AutoMap autoMap;

        #region variables
        public event ThreadExceptionEventHandler ThreadException;

        internal bool Continue = true;
        internal Thread thread;
        internal int _conversationTimeout;
        internal SynchronizationContext context = new SynchronizationContext();
        internal DbContext _context;
        internal TEntity MyTable = new TEntity();
        internal Expression<Func<TEntity, bool>> _query;
        internal string _BeginStoredProcedure;
        internal List<TEntity> mylist;
        internal object Notify = new object();
        internal bool _FirstLook;
        internal bool _FirstLookDone = false;
        internal bool _Loop = false;
        private List<string> Listeners = new List<string>();

        public delegate void CallbackEventHandlerExceptions(List<ExceptionData> ExceptionData, string ListenerID);
        public delegate void CallbackEventHandlerListOfTEntity(List<TEntity> List, string ListenerID);
        public delegate void CallbackEventHandlerListOfString(List<string> List, string ListenerID);
        public delegate void CallbackEventHandlerString(string String, string ListenerID);

        private event CallbackEventHandlerListOfTEntity _FirstLookCallBack;
        private event CallbackEventHandlerListOfTEntity _InsertedCallBack;
        private event CallbackEventHandlerListOfTEntity _UpdatedCallBack;
        private event CallbackEventHandlerListOfString _DeletedCallBack;
        private event CallbackEventHandlerExceptions _Exception;
        private event CallbackEventHandlerString _Status;

        #endregion

        #region Get&Set variables
        public string ConnectionStringText { get => ConnectionStringBuilder.ConnectionString; set => ConnectionStringBuilder = new SqlConnectionStringBuilder(value + "; MultipleActiveResultSets = true"); }

        public SqlConnectionStringBuilder ConnectionStringBuilder { get; private set; }

        public int ConversationTimeout { get => _conversationTimeout; set => _conversationTimeout = value; }

        public state State { get; private set; }

        public event CallbackEventHandlerListOfTEntity FirstLookCallBack { add => _FirstLookCallBack += value; remove => _FirstLookCallBack -= value; }

        public event CallbackEventHandlerListOfTEntity InsertedCallBack { add => _InsertedCallBack += value; remove => _InsertedCallBack -= value; }

        public event CallbackEventHandlerListOfTEntity UpdatedCallBack { add => _UpdatedCallBack += value; remove => _UpdatedCallBack -= value; }

        public event CallbackEventHandlerListOfString DeletedCallBack { add => _DeletedCallBack += value; remove => _DeletedCallBack -= value; }

        public event CallbackEventHandlerExceptions Exception { add => _Exception += value; remove => _Exception -= value; }

        public event CallbackEventHandlerString Status { add => _Status += value; remove => _Status -= value; }
        #endregion

        #region Initializer
        public EntityChangeNotification(ITry _try, AutoMap autoMap, Expression<Func<TEntity, bool>> query, string BeginStoredProcedure)
        {
            this.@try = _try;
            this.autoMap = autoMap;
            var start = @try.Execute(() =>
            {
                ConversationTimeout = 600;
                _context = new TDbContext();
                _query = query;
                _BeginStoredProcedure = BeginStoredProcedure;
                ConnectionStringText = _context.Database.GetDbConnection().ConnectionString;
                SqlDependency sqlDependency = new SqlDependency();
                SqlDependency.Start(ConnectionStringText);
                return true;
            }, -1);
            if (!start.Result)
            {
                Continue = false;
                OnException(start.ExceptionData, null);
            }
        }
        #endregion

        public void BeginMonitor(bool _FirstLook, string ident)
        {
            _FirstLook = (Listeners.Count() > 0) ? false : _FirstLook;
            string ListenerID = Guid.NewGuid().ToString();
            Listeners.Add(ListenerID);
            @try.Execute(() => MonitorThread(_FirstLook, ident, ListenerID), Retry.DefultTryNum.Infinity);
        }

        private async Task<bool> MonitorThread(bool _FirstLook, string ident, string ListenerID)
        {
            State = state.Conected;
            try
            {
                if (_FirstLook)
                {
                    await @try.ExecuteAsync(() => FirstLook(ListenerID), -1);
                }
                MonitorLoop(ident, ListenerID);

                return true;
            }
            catch (Exception ex)
            {
                ThreadExceptionEventArgs e = new ThreadExceptionEventArgs(ex);
                OnThreadException(e);
            }
            return false;
        }

        private async Task<bool> FirstLook(string ListenerID)//, out SqlConnection  connection)
        {
            OnStatus(" Get last look " + DateTime.Now.TimeOfDay, ListenerID);
            var DBConTEXT = new TDbContext();
            var last = @try.Execute(() => DBConTEXT.Set<TEntity>().Where(_query).ToList(), -1);
            if (last.Worked)
            {
                if (last.Result != null)
                {
                    @try.Execute(async () =>
                    {
                        _FirstLookCallBack.Invoke(last.Result, ListenerID);
                        return true;
                    }, -1);
                }
                _FirstLookDone = true;
                _Loop = true;

                // Notify listeners that data is ready
                OnStatus(" done " + DateTime.Now.TimeOfDay, ListenerID);
            }
            else
                OnException(last.ExceptionData, ListenerID);
            return false;
        }

        private void MonitorLoop(string ident, string ListenerID)
        {

            while (!_FirstLookDone)
                Thread.Sleep(new TimeSpan(0, 0, 3));
            while (_Loop)
            {
                var task = @try.ExecuteAsync(async () =>
                {
                    return GetNewData(ident, ListenerID);
                }, Retry.DefultTryNum.Infinity);
                task.ContinueWith((t) =>
                {
                    if (context != null)
                        context.Send(o => ParseNotifications(t.Result.Result, ListenerID), null);
                    else
                        ParseNotifications(t.Result.Result, ListenerID);
                }, TaskContinuationOptions.OnlyOnRanToCompletion);
            }
        }

        private List<SqlXml> GetNewData(string ident, string ListenerID)
        {
            var connection = new SqlConnection(ConnectionStringBuilder.ConnectionString);
            connection.InfoMessage += (object sender, SqlInfoMessageEventArgs e) =>
            {
                if (e.Message != null)
                    Console.WriteLine(e.Message);
            };
            connection.Open();

            int conversationTimeout = ConversationTimeout; // atomic pre-read of property value

            OnStatus(" Start Monitor " + DateTime.Now.TimeOfDay, ListenerID);
            var notifications = new List<SqlXml>();
            var command = new SqlCommand { CommandText = _BeginStoredProcedure, Connection = connection, CommandType = CommandType.StoredProcedure };
            command.Parameters.AddWithValue("@ident", ident);
            command.Parameters.AddWithValue("@conversationTimeout", conversationTimeout + 60);
            command.Parameters.Add(new SqlParameter { ParameterName = "@fullName", SqlDbType = SqlDbType.NVarChar, Size = 55, Direction = ParameterDirection.Output, Value = String.Empty });
            command.ExecuteNonQuery();
            string fullName = (string)command.Parameters[2].Value;
            string commandText = String.Format("WAITFOR ( receive cast(message_body as xml) FROM [dbo].[{0}]) ", fullName);
            string notificationOptions = String.Format("Service=[dbo].[{0}]; Local Database={1}", fullName, ConnectionStringBuilder.InitialCatalog);

            command = new SqlCommand(commandText, connection);
            var notificationRequest = new SqlNotificationRequest
            {
                UserData = ident,
                Options = notificationOptions,
                Timeout = conversationTimeout
            };
            command.Notification = notificationRequest;
            command.CommandTimeout = conversationTimeout + 15;
            using (var reader = command.ExecuteReader())
            {
                while (reader != null && reader.Read())
                {
                    notifications.Add(reader.GetSqlXml(0));
                }
                connection.Close();
                return notifications;
            }
            throw new Exception("No data here " + ListenerID);
        }

        private void ParseNotifications(object state, string ListenerID)
        {
            if (state != null)
                foreach (SqlXml xml in (List<SqlXml>)state)
                {
                    XmlReader reader = xml.CreateReader();
                    while (reader.Read())
                    {

                        OnStatus(" New data is coming " + DateTime.Now.TimeOfDay, ListenerID);
                        if (reader.NodeType == XmlNodeType.Element)
                        {
                            lock (Notify)
                            {
                                switch (reader.Name)
                                {
                                    case "Inserted":
                                        {
                                            _InsertedCallBack(autoMap.AutoMapXmlReader(reader, MyTable).ToList(), ListenerID);
                                        }
                                        break;
                                    case "Updated":
                                        {
                                            _UpdatedCallBack(autoMap.AutoMapXmlReader(reader, MyTable).ToList(), ListenerID);
                                        }
                                        break;
                                    case "Deleted":
                                        {
                                            reader.Read();
                                            List<string> DeletedIDs = new List<string>();
                                            while (reader.IsStartElement())
                                            {
                                                DeletedIDs.Add(reader.ReadElementContentAsString());
                                            }
                                            _DeletedCallBack(DeletedIDs, ListenerID);
                                        }
                                        break;
                                }
                            }
                        }
                    }
                }

        }

        public void Close()
        {
            SqlDependency.Stop(ConnectionStringText);
            _Loop = false;
            State = state.Disconected;
        }

        protected void OnStatus(string NewStatus, string ListenerID) => _Status?.Invoke(NewStatus, ListenerID);

        protected void OnThreadException(ThreadExceptionEventArgs e) => ThreadException?.Invoke(this, e);


        protected virtual void OnException(List<ExceptionData> exceptionData, string ListenerID) => _Exception?.Invoke(exceptionData, ListenerID);

        #region Dispose voides
        protected virtual void Dispose(bool disposing)
        {
            if (disposing)
            {
                SqlDependency.Stop(ConnectionStringText);

                if (_context != null)
                {
                    _context.Dispose();
                    _context = null;
                }
            }
        }

        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }
        #endregion

    }
}
